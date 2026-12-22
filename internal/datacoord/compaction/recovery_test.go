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
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	ctask "github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	globaltask "github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestNewCompactionTaskHasNoAdmissionSideEffects(t *testing.T) {
	inspector := &Inspector{} // No metadata/allocator is needed for construction.
	for _, kind := range []datapb.CompactionType{
		datapb.CompactionType_MixCompaction, datapb.CompactionType_SortCompaction,
		datapb.CompactionType_Level0DeleteCompaction, datapb.CompactionType_ClusteringCompaction,
		datapb.CompactionType_BumpSchemaVersionCompaction,
	} {
		t.Run(kind.String(), func(t *testing.T) {
			plan := &datapb.CompactionTask{PlanID: 10, Type: kind, State: datapb.CompactionTaskState_executing}
			before := proto.Clone(plan)
			task, err := inspector.newCompactionTask(plan)
			require.NoError(t, err)
			require.Same(t, plan, task.GetTaskProto())
			require.True(t, proto.Equal(before, plan))
		})
	}
}

func TestRecoverCompactionTaskFromDurableGroup(t *testing.T) {
	for _, kind := range []datapb.CompactionType{
		datapb.CompactionType_MixCompaction, datapb.CompactionType_SortCompaction,
		datapb.CompactionType_ClusteringCompaction, datapb.CompactionType_BumpSchemaVersionCompaction,
	} {
		for _, state := range []datapb.CompactionTaskState{
			datapb.CompactionTaskState_executing, datapb.CompactionTaskState_pipelining,
			datapb.CompactionTaskState_failed, datapb.CompactionTaskState_timeout, datapb.CompactionTaskState_completed,
		} {
			t.Run(fmt.Sprintf("%s/%s", kind, state), func(t *testing.T) {
				plan := &datapb.CompactionTask{
					PlanID: 10, CollectionID: 100, InputSegments: []int64{1},
					Type: kind, State: state, NodeID: 7, CreateTs: 123, StartTime: 45,
					FailReason: "persisted decision", RetryTimes: 2,
				}
				before := proto.Clone(plan)
				group := &model.SegmentChangeGroup{GroupID: 10, NewSegmentIDs: []int64{2, 3}}
				wantResults := []int64{2, 3}
				if kind == datapb.CompactionType_SortCompaction {
					group.SortJobs = map[int64]model.SegmentChangeSortJob{10: {InputSegmentID: 1, OutputSegmentID: 2}}
					wantResults = []int64{2}
				}
				mt := ctask.NewMockCompactionMeta(t)
				mt.EXPECT().GetCompactionChangeGroup(plan).Return(group, nil).Once()
				mt.EXPECT().SetSegmentsCompacting(mock.Anything, []int64{1}, true).Once()
				inspector := &Inspector{meta: mt}
				task, err := inspector.recoverCompactionTask(plan)
				require.NoError(t, err)
				want := state
				if state == datapb.CompactionTaskState_executing || state == datapb.CompactionTaskState_pipelining {
					want = datapb.CompactionTaskState_meta_saved
					if kind == datapb.CompactionType_ClusteringCompaction {
						want = datapb.CompactionTaskState_indexing
					}
					require.Equal(t, taskcommon.Finished, task.GetTaskState(), "durable output must not rerun on a worker")
					require.False(t, task.NeedReAssignNodeID())
				}
				restored := task.GetTaskProto()
				require.Equal(t, want, restored.GetState())
				require.Equal(t, wantResults, restored.GetResultSegments())
				require.Equal(t, plan.GetCreateTs(), restored.GetCreateTs())
				require.Equal(t, plan.GetStartTime(), restored.GetStartTime())
				require.Equal(t, plan.GetFailReason(), restored.GetFailReason())
				require.Equal(t, plan.GetRetryTimes(), restored.GetRetryTimes())
				require.True(t, proto.Equal(before, plan), "recovery must not mutate the persisted proto")
			})
		}
	}
}

func TestEnqueueCompactionRejectsDurableGroup(t *testing.T) {
	mt := ctask.NewMockCompactionMeta(t)
	plan := &datapb.CompactionTask{
		PlanID: 10, Type: datapb.CompactionType_MixCompaction,
		State: datapb.CompactionTaskState_executing, InputSegments: []int64{1}, CreateTs: 123,
	}
	before := proto.Clone(plan)
	mt.EXPECT().GetCompactionChangeGroup(plan).Return(&model.SegmentChangeGroup{GroupID: 10}, nil).Once()
	// No allocator/catalog is installed: duplicate admission must stop before
	// stamping a new create time, saving task state or releasing group parents.
	inspector := &Inspector{meta: mt}
	require.ErrorIs(t, inspector.EnqueueCompaction(plan), merr.ErrCompactionPlanConflict)
	require.True(t, proto.Equal(before, plan))
}

func TestRecoverL0DoesNotApplyNewTaskExclusion(t *testing.T) {
	for _, state := range []datapb.CompactionTaskState{datapb.CompactionTaskState_executing, datapb.CompactionTaskState_pipelining} {
		t.Run(state.String(), func(t *testing.T) {
			mt := ctask.NewMockCompactionMeta(t)
			plan := &datapb.CompactionTask{
				PlanID: 10, Type: datapb.CompactionType_Level0DeleteCompaction,
				State: state, Channel: "ch-1", InputSegments: []int64{1}, NodeID: 7,
			}
			mt.EXPECT().GetCompactionChangeGroup(plan).Return(nil, nil).Once()
			mt.EXPECT().ValidateSegmentStateBeforeCompleteCompactionMutation(plan).Return(nil).Once()
			mt.EXPECT().ReserveGroupSort(plan).Return(false).Once()
			mt.EXPECT().CheckAndSetSegmentsCompacting(mock.Anything, []int64{1}).Return(true, true).Once()
			// SegmentChangeL0Channels must not be queried during recovery.
			inspector := &Inspector{meta: mt}
			recovered, err := inspector.recoverCompactionTask(plan)
			require.NoError(t, err)
			require.Equal(t, state, recovered.GetTaskProto().GetState())
			require.Equal(t, int64(7), recovered.GetTaskProto().GetNodeID())
		})
	}
}

func TestRecoverUnfinishedGroupSortClaimsPrivateInput(t *testing.T) {
	mt := ctask.NewMockCompactionMeta(t)
	plan := &datapb.CompactionTask{
		PlanID: 10, Type: datapb.CompactionType_SortCompaction,
		State: datapb.CompactionTaskState_pipelining, InputSegments: []int64{1},
	}
	mt.EXPECT().GetCompactionChangeGroup(plan).Return(nil, nil).Once()
	mt.EXPECT().ValidateSegmentStateBeforeCompleteCompactionMutation(plan).Return(nil).Once()
	mt.EXPECT().ReserveGroupSort(plan).Return(true).Once()
	// Generic input reservation would reject a staged, private group member.
	inspector := &Inspector{meta: mt}
	recovered, err := inspector.recoverCompactionTask(plan)
	require.NoError(t, err)
	require.Equal(t, datapb.CompactionTaskState_pipelining, recovered.GetTaskProto().GetState())
}

func TestLoadMetaPreservesTasksOnRecoveryError(t *testing.T) {
	for _, failure := range []error{merr.WrapErrDataIntegrityMsg("conflicting lineage"), merr.WrapErrServiceUnavailableMsg("retry"), context.DeadlineExceeded} {
		t.Run(failure.Error(), func(t *testing.T) {
			mt := ctask.NewMockCompactionMeta(t)
			catalog := mocks.NewGenericCatalog(t)
			taskMeta := ctask.NewCompactionTaskMetaOverCatalog(catalog)
			plan := &datapb.CompactionTask{
				PlanID: 10, Type: datapb.CompactionType_MixCompaction,
				State: datapb.CompactionTaskState_executing, InputSegments: []int64{1},
			}
			taskMeta.SaveCompactionTaskMemory(plan)
			mt.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, failure).Once()
			inspector := &Inspector{meta: mt, compactionTaskMeta: taskMeta, stopCh: make(chan struct{})}
			require.ErrorIs(t, inspector.LoadMeta(), failure)
			inspector.Stop()
			require.Len(t, taskMeta.GetCompactionTasks()[0], 1)
			catalog.AssertNotCalled(t, "DropCompactionTask", mock.Anything, mock.Anything)
		})
	}
}

func TestLoadMetaDiscardsObsoletePlan(t *testing.T) {
	mt := ctask.NewMockCompactionMeta(t)
	catalog := mocks.NewGenericCatalog(t)
	taskMeta := ctask.NewCompactionTaskMetaOverCatalog(catalog)
	plan := &datapb.CompactionTask{
		PlanID: 10, Type: datapb.CompactionType_MixCompaction,
		State: datapb.CompactionTaskState_pipelining, InputSegments: []int64{1},
	}
	taskMeta.SaveCompactionTaskMemory(plan)
	mt.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Once()
	mt.EXPECT().ValidateSegmentStateBeforeCompleteCompactionMutation(mock.Anything).Return(merr.WrapErrSegmentNotFound(1)).Once()
	dropped := make(chan struct{})
	catalog.EXPECT().Update(mock.Anything, mocks.DropOf(metastore.CompactionTaskType)).Run(mocks.RunSaved(func(context.Context, *datapb.CompactionTask) { close(dropped) })).Return(nil).Once()
	inspector := &Inspector{meta: mt, compactionTaskMeta: taskMeta, stopCh: make(chan struct{})}
	defer inspector.Stop()
	require.NoError(t, inspector.LoadMeta())
	select {
	case <-dropped:
	case <-time.After(5 * time.Second):
		t.Fatal("obsolete task was not cleaned")
	}
}

func TestLoadMetaRestoresDurableGroupWithoutWorkerAssignment(t *testing.T) {
	mt := ctask.NewMockCompactionMeta(t)
	scheduler := globaltask.NewMockGlobalScheduler(t)
	taskMeta := ctask.NewCompactionTaskMetaOverCatalog(nil)
	plan := &datapb.CompactionTask{
		PlanID: 10, Type: datapb.CompactionType_MixCompaction,
		State: datapb.CompactionTaskState_pipelining, InputSegments: []int64{1},
	}
	taskMeta.SaveCompactionTaskMemory(plan)
	mt.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(&model.SegmentChangeGroup{GroupID: 10, NewSegmentIDs: []int64{2}}, nil).Once()
	mt.EXPECT().SetSegmentsCompacting(mock.Anything, []int64{1}, true).Once()
	scheduler.EXPECT().Enqueue(mock.MatchedBy(func(task globaltask.Task) bool {
		return task.GetTaskState() == taskcommon.Finished
	})).Once()
	inspector := &Inspector{
		meta: mt, compactionTaskMeta: taskMeta, scheduler: scheduler,
		executingTasks:            make(map[int64]ctask.CompactionTask),
		executingTasksByChannel:   make(map[string]map[int64]struct{}),
		executingTaskMetricNodeID: make(map[int64]int64),
		stopCh:                    make(chan struct{}),
	}
	defer inspector.Stop()
	require.NoError(t, inspector.LoadMeta())
	require.Contains(t, inspector.executingTasks, int64(10))
	require.Equal(t, datapb.CompactionTaskState_meta_saved, inspector.executingTasks[10].GetTaskProto().GetState())
	require.Equal(t, datapb.CompactionTaskState_pipelining, plan.GetState())
}

func TestLoadMetaQueuesUnfinishedTaskWithoutRestamping(t *testing.T) {
	mt := ctask.NewMockCompactionMeta(t)
	taskMeta := ctask.NewCompactionTaskMetaOverCatalog(nil)
	plan := &datapb.CompactionTask{
		PlanID: 10, Type: datapb.CompactionType_MixCompaction,
		State: datapb.CompactionTaskState_pipelining, InputSegments: []int64{1}, CreateTs: 123, StartTime: 45,
	}
	taskMeta.SaveCompactionTaskMemory(plan)
	mt.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Once()
	mt.EXPECT().ValidateSegmentStateBeforeCompleteCompactionMutation(mock.Anything).Return(nil).Once()
	mt.EXPECT().ReserveGroupSort(mock.Anything).Return(false).Once()
	mt.EXPECT().CheckAndSetSegmentsCompacting(mock.Anything, []int64{1}).Return(true, true).Once()
	inspector := &Inspector{
		meta: mt, compactionTaskMeta: taskMeta, stopCh: make(chan struct{}),
		queueTasks: NewCompactionQueue(8, func(ctask.CompactionTask) int { return 0 }),
	}
	defer inspector.Stop()
	require.NoError(t, inspector.LoadMeta())
	require.Equal(t, 1, inspector.queueTasks.Len())
	restored, err := inspector.queueTasks.Dequeue()
	require.NoError(t, err)
	require.True(t, proto.Equal(plan, restored.GetTaskProto()))
}

func TestLoadMeta_DispatchedObsoleteTaskTrackedUntilDropWithoutUnlockingSegments(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(Params.DataCoordCfg.TaskScheduleInterval.Key, "10")
	defer paramtable.Get().Reset(Params.DataCoordCfg.TaskScheduleInterval.Key)

	for _, tc := range []struct {
		name     string
		claimErr error
	}{
		{name: "segment_not_found", claimErr: merr.WrapErrSegmentNotFound(101)},
		{name: "compaction_plan_conflict", claimErr: merr.WrapErrCompactionPlanConflict("busy")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mt := ctask.NewMockCompactionMeta(t)
			mt.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
			mt.EXPECT().ValidateSegmentStateBeforeCompleteCompactionMutation(mock.Anything).Return(tc.claimErr).Once()
			// SetSegmentsCompacting MUST NOT be called when cleaning ownsSegmentLocks=false task,
			// so active tasks owning those segments are never unlocked prematurely.

			catalog := mocks.NewGenericCatalog(t)
			var lastSaved *datapb.CompactionTask
			catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.CompactionTaskType)).RunAndReturn(mocks.OnSaved(func(_ context.Context, ct *datapb.CompactionTask) error {
				lastSaved = proto.Clone(ct).(*datapb.CompactionTask)
				return nil
			})).Maybe()
			taskMeta := ctask.NewCompactionTaskMetaOverCatalog(catalog)
			plan := &datapb.CompactionTask{
				PlanID:        701,
				Type:          datapb.CompactionType_MixCompaction,
				Channel:       "ch-dropped",
				State:         datapb.CompactionTaskState_executing,
				NodeID:        3,
				InputSegments: []int64{101, 102},
			}
			taskMeta.SaveCompactionTaskMemory(plan)

			dropped := make(chan struct{})
			cluster := session.NewMockCluster(t)
			cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{}).Maybe()
			cluster.EXPECT().QueryCompaction(int64(3), &datapb.CompactionStateRequest{PlanID: 701}).
				Return(&datapb.CompactionPlanResult{
					PlanID:   701,
					State:    datapb.CompactionTaskState_completed,
					Segments: []*datapb.CompactionSegment{{SegmentID: 9999}},
				}, nil).Once()
			cluster.EXPECT().DropCompaction(int64(3), int64(701)).
				RunAndReturn(func(int64, int64) error {
					close(dropped)
					return nil
				}).Once()

			sched := globaltask.NewGlobalTaskScheduler(context.Background(), cluster)
			inspector := NewCompactionInspector(mt, taskMeta, nil, nil, nil, nil, nil, nil, nil, sched, sched, index.NewTestVersionManager())
			defer inspector.Stop()

			require.NoError(t, inspector.LoadMeta())
			require.False(t, inspector.HasCompactionTask(701), "obsolete dispatched task must not enter executingTasks")
			require.Equal(t, 0, sched.GetPendingTaskCount(taskcommon.Compaction), "must enter runningTasks, never pendingTasks")
			remover := sched.(globaltask.PendingTaskRemover)
			require.True(t, remover.HasTask(701))

			sched.Start()
			defer sched.Stop()

			select {
			case <-dropped:
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for DropCompaction on obsolete dispatched task")
			}

			require.Eventually(t, func() bool {
				return !remover.HasTask(701)
			}, 5*time.Second, 5*time.Millisecond)

			inspector.checkCanceledTasks()
			inspector.cleanFailedTasks()

			require.NotNil(t, lastSaved)
			require.Equal(t, datapb.CompactionTaskState_cleaned, lastSaved.GetState())
		})
	}
}

func TestLoadMeta_UndispatchedCanceledTaskDoesNotResurrect(t *testing.T) {
	paramtable.Init()

	mt := ctask.NewMockCompactionMeta(t)
	mt.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
	mt.EXPECT().SetSegmentsCompacting(mock.Anything, mock.Anything, false).Return().Twice()

	catalog := mocks.NewGenericCatalog(t)
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.CompactionTaskType)).Return(nil).Maybe()
	taskMeta := ctask.NewCompactionTaskMetaOverCatalog(catalog)

	queuedProto := &datapb.CompactionTask{
		PlanID:        801,
		Type:          datapb.CompactionType_MixCompaction,
		Channel:       "ch-gone",
		State:         datapb.CompactionTaskState_pipelining,
		NodeID:        meta.NullNodeID,
		InputSegments: []int64{11},
	}
	pendingProto := &datapb.CompactionTask{
		PlanID:        802,
		Type:          datapb.CompactionType_MixCompaction,
		Channel:       "ch-gone",
		State:         datapb.CompactionTaskState_pipelining,
		NodeID:        meta.NullNodeID,
		InputSegments: []int64{12},
	}
	taskMeta.SaveCompactionTaskMemory(queuedProto)
	taskMeta.SaveCompactionTaskMemory(pendingProto)

	sched := globaltask.NewGlobalTaskScheduler(context.Background(), session.NewMockCluster(t))
	defer sched.Stop()
	inspector := NewCompactionInspector(mt, taskMeta, nil, nil, nil, nil, nil, nil, nil, sched, sched, index.NewTestVersionManager())
	defer inspector.Stop()

	require.NoError(t, inspector.submitTask(ctask.NewMixCompactionTask(queuedProto, nil, mt, taskMeta, index.NewTestVersionManager())))
	inspector.restoreTask(ctask.NewMixCompactionTask(pendingProto, nil, mt, taskMeta, index.NewTestVersionManager()))

	inspector.RemoveTasksByChannel("ch-gone")
	inspector.checkCanceledTasks()
	inspector.cleanFailedTasks()

	require.Equal(t, datapb.CompactionTaskState_cleaned, taskMeta.GetCompactionTasksByTriggerID(0)[0].GetState())
	require.Equal(t, datapb.CompactionTaskState_cleaned, taskMeta.GetCompactionTasksByTriggerID(0)[1].GetState())

	// Restart: LoadMeta on a fresh Inspector must abandon both cleaned tasks without resurrecting them.
	sched2 := globaltask.NewGlobalTaskScheduler(context.Background(), session.NewMockCluster(t))
	defer sched2.Stop()
	restarted := NewCompactionInspector(mt, taskMeta, nil, nil, nil, nil, nil, nil, nil, sched2, sched2, index.NewTestVersionManager())
	defer restarted.Stop()

	require.NoError(t, restarted.LoadMeta())
	require.Equal(t, 0, restarted.queueTasks.Len())
	require.Empty(t, restarted.executingTasks)
	require.Empty(t, restarted.canceledTasks)
	require.Equal(t, 0, sched2.GetPendingTaskCount(taskcommon.Compaction))
}

func TestLoadMeta_IndependentCatalogReload_AllDispatchedStates(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(Params.DataCoordCfg.TaskScheduleInterval.Key, "10")
	defer paramtable.Get().Reset(Params.DataCoordCfg.TaskScheduleInterval.Key)

	cases := []struct {
		name               string
		compType           datapb.CompactionType
		persistedState     datapb.CompactionTaskState
		persistedNodeID    int64
		expectedFinalState datapb.CompactionTaskState
	}{
		{
			name:               "crash_after_pre_dispatch_executing_save",
			compType:           datapb.CompactionType_MixCompaction,
			persistedState:     datapb.CompactionTaskState_executing,
			persistedNodeID:    3,
			expectedFinalState: datapb.CompactionTaskState_failed,
		},
		{
			name:               "crash_after_failed_before_drop",
			compType:           datapb.CompactionType_MixCompaction,
			persistedState:     datapb.CompactionTaskState_failed,
			persistedNodeID:    4,
			expectedFinalState: datapb.CompactionTaskState_failed,
		},
		{
			name:               "crash_after_timeout_before_drop",
			compType:           datapb.CompactionType_MixCompaction,
			persistedState:     datapb.CompactionTaskState_timeout,
			persistedNodeID:    6,
			expectedFinalState: datapb.CompactionTaskState_failed,
		},
		{
			name:               "crash_clustering_pipelining_with_stale_nodeID",
			compType:           datapb.CompactionType_ClusteringCompaction,
			persistedState:     datapb.CompactionTaskState_pipelining,
			persistedNodeID:    7,
			expectedFinalState: datapb.CompactionTaskState_failed,
		},
	}

	for idx, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			kv := meta.NewMetaMemoryKV()
			planID := int64(900 + idx)

			// Process 1: Persist task state with valid PreAllocatedSegmentIDs
			// (avoiding CompactionTaskMeta.reloadFromKV's legacy nil-range rewrite)
			// and simulate abrupt crash.
			cat1 := datacoord.NewCatalog(kv, "")
			tm1, err := ctask.NewCompactionTaskMeta(ctx, cat1)
			require.NoError(t, err)
			require.NoError(t, tm1.SaveCompactionTask(ctx, &datapb.CompactionTask{
				PlanID:                 planID,
				TriggerID:              1,
				Type:                   tc.compType,
				Channel:                "ch-crash-reload",
				State:                  tc.persistedState,
				NodeID:                 tc.persistedNodeID,
				InputSegments:          []int64{101, 102},
				PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 1000, End: 1010},
			}))

			// Process 2: Independent catalog reload from the same persistent KV.
			cat2 := datacoord.NewCatalog(kv, "")
			tm2, err := ctask.NewCompactionTaskMeta(ctx, cat2)
			require.NoError(t, err)
			beforeLoad := tm2.GetCompactionTasksByTriggerID(1)
			require.Len(t, beforeLoad, 1)
			require.Equal(t, tc.persistedState, beforeLoad[0].GetState(),
				"catalog reload must preserve exact persisted state before LoadMeta")
			require.Equal(t, tc.persistedNodeID, beforeLoad[0].GetNodeID())

			mt := ctask.NewMockCompactionMeta(t)
			mt.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
			mt.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
			mt.EXPECT().ValidateSegmentStateBeforeCompleteCompactionMutation(mock.Anything).
				Return(merr.WrapErrSegmentNotFound(101)).Once()
			// SetSegmentsCompacting MUST NOT be called (ownsSegmentLocks=false).

			dropped := make(chan struct{})
			cluster := session.NewMockCluster(t)
			cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{}).Maybe()
			// First poll sees DataNode still executing -> must NOT drop early!
			cluster.EXPECT().QueryCompaction(tc.persistedNodeID, &datapb.CompactionStateRequest{PlanID: planID}).
				Return(&datapb.CompactionPlanResult{PlanID: planID, State: datapb.CompactionTaskState_executing}, nil).Once()
			// Second poll sees DataNode finished -> skips commit -> DropCompaction!
			cluster.EXPECT().QueryCompaction(tc.persistedNodeID, &datapb.CompactionStateRequest{PlanID: planID}).
				Return(&datapb.CompactionPlanResult{
					PlanID:   planID,
					State:    datapb.CompactionTaskState_completed,
					Segments: []*datapb.CompactionSegment{{SegmentID: 8888}},
				}, nil).Once()
			cluster.EXPECT().DropCompaction(tc.persistedNodeID, planID).
				RunAndReturn(func(int64, int64) error {
					close(dropped)
					return nil
				}).Once()

			sched := globaltask.NewGlobalTaskScheduler(ctx, cluster)
			inspector := NewCompactionInspector(mt, tm2, nil, nil, nil, nil, nil, nil, nil, sched, sched, index.NewTestVersionManager())
			defer inspector.Stop()

			require.NoError(t, inspector.LoadMeta())
			require.Equal(t, 0, sched.GetPendingTaskCount(taskcommon.Compaction), "recovered task must enter runningTasks, never pendingTasks")
			remover := sched.(globaltask.PendingTaskRemover)
			require.True(t, remover.HasTask(planID))

			sched.Start()
			defer sched.Stop()

			select {
			case <-dropped:
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for DropCompaction after restart reload")
			}

			require.Eventually(t, func() bool {
				return !remover.HasTask(planID)
			}, 5*time.Second, 5*time.Millisecond)

			inspector.checkCanceledTasks()
			inspector.cleanFailedTasks()

			// Process 3: Reload catalog again -> persisted as cleaned with cleared NodeID and preserved TerminalState!
			cat3 := datacoord.NewCatalog(kv, "")
			tm3, err := ctask.NewCompactionTaskMeta(ctx, cat3)
			require.NoError(t, err)
			reloaded := tm3.GetCompactionTasksByTriggerID(1)
			require.Len(t, reloaded, 1)
			require.Equal(t, datapb.CompactionTaskState_cleaned, reloaded[0].GetState())
			require.Equal(t, tc.expectedFinalState, reloaded[0].GetTerminalState())
			require.Equal(t, int64(meta.NullNodeID), reloaded[0].GetNodeID())
		})
	}
}

func TestLoadMeta_IndependentCatalogReload_NormalClaimableRestorePendingDrop(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(Params.DataCoordCfg.TaskScheduleInterval.Key, "10")
	defer paramtable.Get().Reset(Params.DataCoordCfg.TaskScheduleInterval.Key)

	for _, state := range []datapb.CompactionTaskState{
		datapb.CompactionTaskState_failed,
		datapb.CompactionTaskState_timeout,
	} {
		t.Run("normal_claimable_"+state.String()+"_with_nodeID_verifies_worker_and_retries_drop_then_unlocks_segments", func(t *testing.T) {
			ctx := context.Background()
			kv := meta.NewMetaMemoryKV()
			planID := int64(950 + state)
			const nodeID int64 = 4

			cat1 := datacoord.NewCatalog(kv, "")
			tm1, err := ctask.NewCompactionTaskMeta(ctx, cat1)
			require.NoError(t, err)
			require.NoError(t, tm1.SaveCompactionTask(ctx, &datapb.CompactionTask{
				PlanID:                 planID,
				TriggerID:              2,
				Type:                   datapb.CompactionType_MixCompaction,
				Channel:                "ch-normal-failed",
				State:                  state,
				TerminalState:          state,
				NodeID:                 nodeID,
				InputSegments:          []int64{201, 202},
				PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 2000, End: 2010},
			}))

			cat2 := datacoord.NewCatalog(kv, "")
			tm2, err := ctask.NewCompactionTaskMeta(ctx, cat2)
			require.NoError(t, err)
			beforeLoad := tm2.GetCompactionTasksByTriggerID(2)
			require.Len(t, beforeLoad, 1)
			require.Equal(t, state, beforeLoad[0].GetState())
			require.Equal(t, nodeID, beforeLoad[0].GetNodeID())

			mt := ctask.NewMockCompactionMeta(t)
			mt.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
			mt.EXPECT().ValidateSegmentStateBeforeCompleteCompactionMutation(mock.Anything).Return(nil).Once()
			mt.EXPECT().ReserveGroupSort(mock.Anything).Return(false).Once()
			mt.EXPECT().CheckAndSetSegmentsCompacting(mock.Anything, []int64{201, 202}).Return(true, true).Once()
			var unlockCount atomic.Int32
			mt.EXPECT().SetSegmentsCompacting(mock.Anything, []int64{201, 202}, false).
				Run(func(context.Context, []int64, bool) { unlockCount.Add(1) }).Once()

			dropFirstAttempt := make(chan struct{})
			allowDropSuccess := make(chan struct{})
			dropConfirmed := make(chan struct{})
			cluster := session.NewMockCluster(t)
			cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{}).Maybe()
			// First poll: worker still executing -> must NOT drop early.
			cluster.EXPECT().QueryCompaction(nodeID, &datapb.CompactionStateRequest{PlanID: planID}).
				Return(&datapb.CompactionPlanResult{PlanID: planID, State: datapb.CompactionTaskState_executing}, nil).Once()
			// Second poll: worker finished -> transitions to failed -> DropCompaction called.
			cluster.EXPECT().QueryCompaction(nodeID, &datapb.CompactionStateRequest{PlanID: planID}).
				Return(&datapb.CompactionPlanResult{PlanID: planID, State: state}, nil).Once()
			// First Drop fails transiently -> scheduler MUST keep task and retry Drop without re-querying.
			cluster.EXPECT().DropCompaction(nodeID, planID).RunAndReturn(func(int64, int64) error {
				close(dropFirstAttempt)
				return context.DeadlineExceeded
			}).Once()
			cluster.EXPECT().DropCompaction(nodeID, planID).RunAndReturn(func(int64, int64) error {
				<-allowDropSuccess
				close(dropConfirmed)
				return nil
			}).Once()

			sched := globaltask.NewGlobalTaskScheduler(ctx, cluster)
			inspector := NewCompactionInspector(mt, tm2, nil, nil, nil, nil, nil, nil, nil, sched, sched, index.NewTestVersionManager())
			defer inspector.Stop()

			require.NoError(t, inspector.LoadMeta())
			remover := sched.(globaltask.PendingTaskRemover)
			require.True(t, remover.HasTask(planID))
			require.Equal(t, 0, sched.GetPendingTaskCount(taskcommon.Compaction))

			sched.Start()
			defer sched.Stop()

			// Wait for first failed Drop attempt: segments MUST NOT be unlocked before Drop confirms!
			<-dropFirstAttempt
			inspector.checkCanceledTasks()
			inspector.cleanFailedTasks()
			require.Equal(t, int32(0), unlockCount.Load(), "segments must NOT be unlocked before DropCompaction confirms")
			require.True(t, remover.HasTask(planID))

			close(allowDropSuccess)
			select {
			case <-dropConfirmed:
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for confirmed DropCompaction on restored failed/timeout task")
			}
			require.Eventually(t, func() bool {
				return !remover.HasTask(planID)
			}, 5*time.Second, 5*time.Millisecond)

			inspector.checkCanceledTasks()
			inspector.cleanFailedTasks()
			require.Equal(t, int32(1), unlockCount.Load(), "segment locks must be released strictly once in Clean()")

			cat3 := datacoord.NewCatalog(kv, "")
			tm3, err := ctask.NewCompactionTaskMeta(ctx, cat3)
			require.NoError(t, err)
			reloaded := tm3.GetCompactionTasksByTriggerID(2)
			require.Len(t, reloaded, 1)
			require.Equal(t, datapb.CompactionTaskState_cleaned, reloaded[0].GetState())
			require.Equal(t, datapb.CompactionTaskState_failed, reloaded[0].GetTerminalState())
			require.Equal(t, int64(meta.NullNodeID), reloaded[0].GetNodeID())
		})
	}

	for _, state := range []datapb.CompactionTaskState{
		datapb.CompactionTaskState_completed,
		datapb.CompactionTaskState_meta_saved,
	} {
		t.Run("normal_claimable_"+state.String()+"_with_nodeID_confirms_drop_without_requery", func(t *testing.T) {
			ctx := context.Background()
			kv := meta.NewMetaMemoryKV()
			planID := int64(960 + state)
			const nodeID int64 = 5

			cat1 := datacoord.NewCatalog(kv, "")
			tm1, err := ctask.NewCompactionTaskMeta(ctx, cat1)
			require.NoError(t, err)
			require.NoError(t, tm1.SaveCompactionTask(ctx, &datapb.CompactionTask{
				PlanID:                 planID,
				TriggerID:              3,
				Type:                   datapb.CompactionType_MixCompaction,
				Channel:                "ch-normal-postresult",
				State:                  state,
				NodeID:                 nodeID,
				InputSegments:          []int64{301, 302},
				PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 3000, End: 3010},
			}))

			cat2 := datacoord.NewCatalog(kv, "")
			tm2, err := ctask.NewCompactionTaskMeta(ctx, cat2)
			require.NoError(t, err)
			beforeLoad := tm2.GetCompactionTasksByTriggerID(3)
			require.Len(t, beforeLoad, 1)
			require.Equal(t, state, beforeLoad[0].GetState())
			require.Equal(t, nodeID, beforeLoad[0].GetNodeID())

			mt := ctask.NewMockCompactionMeta(t)
			mt.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
			mt.EXPECT().ValidateSegmentStateBeforeCompleteCompactionMutation(mock.Anything).Return(nil).Once()
			mt.EXPECT().ReserveGroupSort(mock.Anything).Return(false).Once()
			mt.EXPECT().CheckAndSetSegmentsCompacting(mock.Anything, []int64{301, 302}).Return(true, true).Once()
			var unlockCount atomic.Int32
			mt.EXPECT().SetSegmentsCompacting(mock.Anything, []int64{301, 302}, false).
				Run(func(context.Context, []int64, bool) { unlockCount.Add(1) }).Once()

			dropFirstAttempt := make(chan struct{})
			allowDropSuccess := make(chan struct{})
			dropConfirmed := make(chan struct{})
			cluster := session.NewMockCluster(t)
			cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{}).Maybe()
			// QueryCompaction MUST NOT be called for post-result EnqueuePendingDrop tasks!
			cluster.EXPECT().DropCompaction(nodeID, planID).RunAndReturn(func(int64, int64) error {
				close(dropFirstAttempt)
				return context.DeadlineExceeded
			}).Once()
			cluster.EXPECT().DropCompaction(nodeID, planID).RunAndReturn(func(int64, int64) error {
				<-allowDropSuccess
				close(dropConfirmed)
				return nil
			}).Once()

			sched := globaltask.NewGlobalTaskScheduler(ctx, cluster)
			inspector := NewCompactionInspector(mt, tm2, nil, nil, nil, nil, nil, nil, nil, sched, sched, index.NewTestVersionManager())
			defer inspector.Stop()

			require.NoError(t, inspector.LoadMeta())
			require.True(t, inspector.HasCompactionTask(planID), "post-result task must remain in executingTasks")
			remover := sched.(globaltask.PendingTaskRemover)
			require.True(t, remover.HasTask(planID), "post-result task with NodeID>0 must be queued via EnqueuePendingDrop")

			sched.Start()
			defer sched.Stop()

			// Wait for first failed Drop attempt -> task MUST still be tracked in scheduler.
			<-dropFirstAttempt
			require.True(t, remover.HasTask(planID))

			// Drive Process() to completion while Drop is still pending -> checkCompaction
			// must stage it in canceledTasks (NOT cleaningTasks) and MUST NOT unlock segments early!
			require.NoError(t, inspector.checkCompaction())
			if state == datapb.CompactionTaskState_meta_saved {
				// First Process() advances meta_saved -> completed; second returns true.
				require.NoError(t, inspector.checkCompaction())
			}
			require.Equal(t, int32(0), unlockCount.Load(), "segments must NOT be unlocked before DropCompaction confirms and Clean runs")
			inspector.cleaningGuard.RLock()
			_, inCleanEarly := inspector.cleaningTasks[planID]
			inspector.cleaningGuard.RUnlock()
			require.False(t, inCleanEarly, "must not enter cleaningTasks before DropCompaction confirms")

			// Release second Drop attempt -> confirms Drop, clears NodeID, exits scheduler.
			close(allowDropSuccess)
			select {
			case <-dropConfirmed:
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for DropCompaction confirmation")
			}
			require.Eventually(t, func() bool {
				return !remover.HasTask(planID)
			}, 5*time.Second, 5*time.Millisecond)

			inspector.checkCanceledTasks()
			inspector.cleanFailedTasks()
			require.Equal(t, int32(1), unlockCount.Load(), "segments must be unlocked strictly once during Clean()")

			cat3 := datacoord.NewCatalog(kv, "")
			tm3, err := ctask.NewCompactionTaskMeta(ctx, cat3)
			require.NoError(t, err)
			reloaded := tm3.GetCompactionTasksByTriggerID(3)
			require.Len(t, reloaded, 1)
			require.Equal(t, datapb.CompactionTaskState_cleaned, reloaded[0].GetState())
			require.Equal(t, datapb.CompactionTaskState_completed, reloaded[0].GetTerminalState())
			require.Equal(t, int64(meta.NullNodeID), reloaded[0].GetNodeID())
		})
	}

	for _, state := range []datapb.CompactionTaskState{
		datapb.CompactionTaskState_indexing,
		datapb.CompactionTaskState_statistic,
	} {
		t.Run("normal_claimable_clustering_"+state.String()+"_with_nodeID_confirms_drop_without_requery", func(t *testing.T) {
			ctx := context.Background()
			kv := meta.NewMetaMemoryKV()
			planID := int64(980 + state)
			const nodeID int64 = 6

			cat1 := datacoord.NewCatalog(kv, "")
			tm1, err := ctask.NewCompactionTaskMeta(ctx, cat1)
			require.NoError(t, err)
			require.NoError(t, tm1.SaveCompactionTask(ctx, &datapb.CompactionTask{
				PlanID:                 planID,
				TriggerID:              4,
				Type:                   datapb.CompactionType_ClusteringCompaction,
				Channel:                "ch-normal-cluster-post",
				State:                  state,
				NodeID:                 nodeID,
				InputSegments:          []int64{401, 402},
				PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 4000, End: 4010},
			}))

			cat2 := datacoord.NewCatalog(kv, "")
			tm2, err := ctask.NewCompactionTaskMeta(ctx, cat2)
			require.NoError(t, err)
			beforeLoad := tm2.GetCompactionTasksByTriggerID(4)
			require.Len(t, beforeLoad, 1)
			require.Equal(t, state, beforeLoad[0].GetState())
			require.Equal(t, nodeID, beforeLoad[0].GetNodeID())

			mt := ctask.NewMockCompactionMeta(t)
			mt.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
			mt.EXPECT().ValidateSegmentStateBeforeCompleteCompactionMutation(mock.Anything).Return(nil).Once()
			mt.EXPECT().ReserveGroupSort(mock.Anything).Return(false).Once()
			mt.EXPECT().CheckAndSetSegmentsCompacting(mock.Anything, []int64{401, 402}).Return(true, true).Once()

			dropConfirmed := make(chan struct{})
			cluster := session.NewMockCluster(t)
			cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{}).Maybe()
			// QueryCompaction MUST NOT be called for indexing/statistic EnqueuePendingDrop tasks!
			cluster.EXPECT().DropCompaction(nodeID, planID).Return(context.DeadlineExceeded).Once()
			cluster.EXPECT().DropCompaction(nodeID, planID).RunAndReturn(func(int64, int64) error {
				close(dropConfirmed)
				return nil
			}).Once()

			sched := globaltask.NewGlobalTaskScheduler(ctx, cluster)
			inspector := NewCompactionInspector(mt, tm2, nil, nil, nil, nil, nil, nil, nil, sched, sched, index.NewTestVersionManager())
			defer inspector.Stop()

			require.NoError(t, inspector.LoadMeta())
			require.True(t, inspector.HasCompactionTask(planID), "clustering %s task must remain in executingTasks", state.String())
			remover := sched.(globaltask.PendingTaskRemover)
			require.True(t, remover.HasTask(planID), "clustering %s task with NodeID>0 must be queued via EnqueuePendingDrop", state.String())

			sched.Start()
			defer sched.Stop()

			select {
			case <-dropConfirmed:
			case <-time.After(5 * time.Second):
				t.Fatalf("timed out waiting for DropCompaction on restored clustering %s task", state.String())
			}
			require.Eventually(t, func() bool {
				return !remover.HasTask(planID)
			}, 5*time.Second, 5*time.Millisecond)

			cat3 := datacoord.NewCatalog(kv, "")
			tm3, err := ctask.NewCompactionTaskMeta(ctx, cat3)
			require.NoError(t, err)
			reloaded := tm3.GetCompactionTasksByTriggerID(4)
			require.Len(t, reloaded, 1)
			require.Equal(t, state, reloaded[0].GetState(), "Drop confirmation must preserve clustering business state")
			require.Equal(t, int64(meta.NullNodeID), reloaded[0].GetNodeID(), "confirmed Drop must persist cleared NodeID")
		})
	}
}

func TestLoadMeta_IndependentCatalogReload_PublishedNonClusteringPreservesCompleted(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(Params.DataCoordCfg.TaskScheduleInterval.Key, "10")
	defer paramtable.Get().Reset(Params.DataCoordCfg.TaskScheduleInterval.Key)

	taskTypes := []datapb.CompactionType{
		datapb.CompactionType_MixCompaction,
		datapb.CompactionType_Level0DeleteCompaction,
		datapb.CompactionType_BumpSchemaVersionCompaction,
	}
	cases := []struct {
		name           string
		persistedState datapb.CompactionTaskState
		claimErr       error
	}{
		{
			name:           "meta_saved_with_segment_not_found",
			persistedState: datapb.CompactionTaskState_meta_saved,
			claimErr:       merr.WrapErrSegmentNotFound(101),
		},
		{
			name:           "meta_saved_with_compaction_blocked",
			persistedState: datapb.CompactionTaskState_meta_saved,
			claimErr:       merr.WrapErrCompactionBlocked("already replaced"),
		},
		{
			name:           "completed_with_segment_not_found",
			persistedState: datapb.CompactionTaskState_completed,
			claimErr:       merr.WrapErrSegmentNotFound(101),
		},
	}

	planSeq := int64(990)
	for _, taskType := range taskTypes {
		for _, tc := range cases {
			planSeq++
			planID := planSeq
			t.Run(taskType.String()+"/"+tc.name, func(t *testing.T) {
				ctx := context.Background()
				kv := meta.NewMetaMemoryKV()
				const nodeID int64 = 9

				cat1 := datacoord.NewCatalog(kv, "")
				tm1, err := ctask.NewCompactionTaskMeta(ctx, cat1)
				require.NoError(t, err)
				require.NoError(t, tm1.SaveCompactionTask(ctx, &datapb.CompactionTask{
					PlanID:                 planID,
					TriggerID:              5,
					Type:                   taskType,
					Channel:                "ch-published-reload",
					State:                  tc.persistedState,
					NodeID:                 nodeID,
					InputSegments:          []int64{501, 502},
					PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 5000, End: 5010},
				}))

				cat2 := datacoord.NewCatalog(kv, "")
				tm2, err := ctask.NewCompactionTaskMeta(ctx, cat2)
				require.NoError(t, err)
				beforeLoad := tm2.GetCompactionTasksByTriggerID(5)
				require.Len(t, beforeLoad, 1)
				require.Equal(t, tc.persistedState, beforeLoad[0].GetState())
				require.Equal(t, nodeID, beforeLoad[0].GetNodeID())

				mt := ctask.NewMockCompactionMeta(t)
				mt.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
				mt.EXPECT().ValidateSegmentStateBeforeCompleteCompactionMutation(mock.Anything).Return(tc.claimErr).Once()
				// SetSegmentsCompacting MUST NOT be called (ownsSegmentLocks=false, 0 unlocks).

				dropConfirmed := make(chan struct{})
				cluster := session.NewMockCluster(t)
				cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{}).Maybe()
				// QueryCompaction MUST NOT be called: already-published non-clustering tasks
				// go straight through EnqueuePendingDrop -> DropCompaction(9)!
				cluster.EXPECT().DropCompaction(nodeID, planID).RunAndReturn(func(int64, int64) error {
					close(dropConfirmed)
					return nil
				}).Once()

				sched := globaltask.NewGlobalTaskScheduler(ctx, cluster)
				inspector := NewCompactionInspector(mt, tm2, nil, nil, nil, nil, nil, nil, nil, sched, sched, index.NewTestVersionManager())
				defer inspector.Stop()

				require.NoError(t, inspector.LoadMeta())
				remover := sched.(globaltask.PendingTaskRemover)
				require.True(t, remover.HasTask(planID))
				require.Equal(t, 0, sched.GetPendingTaskCount(taskcommon.Compaction))

				sched.Start()
				defer sched.Stop()

				select {
				case <-dropConfirmed:
				case <-time.After(5 * time.Second):
					t.Fatal("timed out waiting for DropCompaction on published non-clustering task")
				}
				require.Eventually(t, func() bool {
					return !remover.HasTask(planID)
				}, 5*time.Second, 5*time.Millisecond)

				inspector.checkCanceledTasks()
				inspector.cleanFailedTasks()

				cat3 := datacoord.NewCatalog(kv, "")
				tm3, err := ctask.NewCompactionTaskMeta(ctx, cat3)
				require.NoError(t, err)
				reloaded := tm3.GetCompactionTasksByTriggerID(5)
				require.Len(t, reloaded, 1)
				require.Equal(t, datapb.CompactionTaskState_cleaned, reloaded[0].GetState())
				require.Equal(t, datapb.CompactionTaskState_completed, reloaded[0].GetTerminalState(),
					"already-published %s/%s task must NEVER be downgraded to failed", taskType.String(), tc.persistedState.String())
				require.Empty(t, reloaded[0].GetFailReason())
				require.Equal(t, int64(meta.NullNodeID), reloaded[0].GetNodeID())
			})
		}
	}
}
