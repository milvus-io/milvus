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
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	ctask "github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	globaltask "github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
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
			catalog := mocks.NewDataCoordCatalog(t)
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
	catalog := mocks.NewDataCoordCatalog(t)
	taskMeta := ctask.NewCompactionTaskMetaOverCatalog(catalog)
	plan := &datapb.CompactionTask{
		PlanID: 10, Type: datapb.CompactionType_MixCompaction,
		State: datapb.CompactionTaskState_pipelining, InputSegments: []int64{1},
	}
	taskMeta.SaveCompactionTaskMemory(plan)
	mt.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Once()
	mt.EXPECT().ValidateSegmentStateBeforeCompleteCompactionMutation(mock.Anything).Return(merr.WrapErrSegmentNotFound(1)).Once()
	dropped := make(chan struct{})
	catalog.EXPECT().DropCompactionTask(mock.Anything, mock.Anything).Run(func(context.Context, *datapb.CompactionTask) { close(dropped) }).Return(nil).Once()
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
		executingTasks: make(map[int64]ctask.CompactionTask), stopCh: make(chan struct{}),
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

func TestGlobalExclusiveCompactionScheduling(t *testing.T) {
	type taskSpec struct {
		name string
		kind datapb.CompactionType
		mode clusteringpb.AnalyzeMode
	}
	// Only TrainAndAssign (TopologyReplace) holds partition-channel exclusivity.
	parents := []taskSpec{
		{"GlobalTrain", datapb.CompactionType_ClusteringCompaction, clusteringpb.AnalyzeMode_TrainAndAssign},
	}
	others := []taskSpec{
		{"Sort", datapb.CompactionType_SortCompaction, clusteringpb.AnalyzeMode_AnalyzeModeUnspecified},
		{"Mix", datapb.CompactionType_MixCompaction, clusteringpb.AnalyzeMode_AnalyzeModeUnspecified},
		{"BumpSchema", datapb.CompactionType_BumpSchemaVersionCompaction, clusteringpb.AnalyzeMode_AnalyzeModeUnspecified},
		{"L0", datapb.CompactionType_Level0DeleteCompaction, clusteringpb.AnalyzeMode_AnalyzeModeUnspecified},
		{"RestoreL0", datapb.CompactionType_RestoreLevel0DeleteCompaction, clusteringpb.AnalyzeMode_AnalyzeModeUnspecified},
		{"Clustering", datapb.CompactionType_ClusteringCompaction, clusteringpb.AnalyzeMode_AnalyzeModeUnspecified},
		{"GlobalShuffle", datapb.CompactionType_ClusteringCompaction, clusteringpb.AnalyzeMode_AssignOnly},
		{"ClusterMaintenance", datapb.CompactionType_ClusterMaintenanceCompaction, clusteringpb.AnalyzeMode_AnalyzeModeUnspecified},
	}
	for _, parentSpec := range parents {
		for _, otherSpec := range others {
			for _, parentFirst := range []bool{true, false} {
				t.Run(fmt.Sprintf("%s/%s/parentFirst=%t", parentSpec.name, otherSpec.name, parentFirst), func(t *testing.T) {
					s := &CompactionPlanHandlerSuite{}
					s.SetT(t)
					s.SetupTest()
					parent := &datapb.CompactionTask{PlanID: 1, Type: parentSpec.kind, Channel: "ch", PartitionID: 10, AnalyzeMode: parentSpec.mode}
					if parentSpec.mode != clusteringpb.AnalyzeMode_AnalyzeModeUnspecified {
						parent.ClusterAttempt = 1
					}
					other := &datapb.CompactionTask{PlanID: 2, Type: otherSpec.kind, Channel: "ch", PartitionID: 10, AnalyzeMode: otherSpec.mode}
					if otherSpec.mode != clusteringpb.AnalyzeMode_AnalyzeModeUnspecified {
						other.ClusterAttempt = 1
					}
					if otherSpec.kind == datapb.CompactionType_ClusterMaintenanceCompaction {
						other.ClusterScope = &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 10, Channel: "ch", FieldId: 101}
					}
					a, b := parent, other
					if !parentFirst {
						a, b = b, a
					}
					executing, err := s.handler.newCompactionTask(a)
					require.NoError(t, err)
					queued, err := s.handler.newCompactionTask(b)
					require.NoError(t, err)
					s.handler.executingTasks[a.PlanID] = executing
					require.NoError(t, s.handler.queueTasks.Enqueue(queued))
					require.Empty(t, s.handler.schedule())
					require.Equal(t, 1, s.handler.queueTasks.Len())
				})
			}
		}
	}
}

func TestConcurrentAssignOnlyAndClusterMaintenanceScheduling(t *testing.T) {
	t.Run("AssignOnly runs concurrently with AssignOnly, Mix, and ClusterMaintenance", func(t *testing.T) {
		s := &CompactionPlanHandlerSuite{}
		s.SetT(t)
		s.SetupTest()
		s.handler.scheduler.(*globaltask.MockGlobalScheduler).EXPECT().Enqueue(mock.Anything).Maybe()

		sh1, err := s.handler.newCompactionTask(&datapb.CompactionTask{
			PlanID: 1, Type: datapb.CompactionType_ClusteringCompaction,
			AnalyzeMode: clusteringpb.AnalyzeMode_AssignOnly, ClusterAttempt: 1,
			CollectionID: 1, PartitionID: 10, Channel: "ch",
		})
		require.NoError(t, err)
		s.handler.executingTasks[1] = sh1

		sh2, err := s.handler.newCompactionTask(&datapb.CompactionTask{
			PlanID: 2, Type: datapb.CompactionType_ClusteringCompaction,
			AnalyzeMode: clusteringpb.AnalyzeMode_AssignOnly, ClusterAttempt: 1,
			CollectionID: 1, PartitionID: 10, Channel: "ch",
		})
		require.NoError(t, err)
		mix, err := s.handler.newCompactionTask(&datapb.CompactionTask{
			PlanID: 3, Type: datapb.CompactionType_MixCompaction,
			CollectionID: 1, PartitionID: 10, Channel: "ch",
		})
		require.NoError(t, err)
		maint, err := s.handler.newCompactionTask(&datapb.CompactionTask{
			PlanID: 4, Type: datapb.CompactionType_ClusterMaintenanceCompaction,
			CollectionID: 1, PartitionID: 10, Channel: "ch",
			ClusterScope: &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 10, Channel: "ch", FieldId: 101},
		})
		require.NoError(t, err)
		require.NoError(t, s.handler.queueTasks.Enqueue(sh2))
		require.NoError(t, s.handler.queueTasks.Enqueue(mix))
		require.NoError(t, s.handler.queueTasks.Enqueue(maint))

		selected := s.handler.schedule()
		require.Len(t, selected, 3)
		require.Equal(t, 0, s.handler.queueTasks.Len())
	})

	t.Run("ClusterMaintenance serialized per scope and concurrent with L0", func(t *testing.T) {
		s := &CompactionPlanHandlerSuite{}
		s.SetT(t)
		s.SetupTest()
		s.handler.scheduler.(*globaltask.MockGlobalScheduler).EXPECT().Enqueue(mock.Anything).Maybe()

		l0, err := s.handler.newCompactionTask(&datapb.CompactionTask{
			PlanID: 1, Type: datapb.CompactionType_Level0DeleteCompaction,
			CollectionID: 1, PartitionID: 10, Channel: "ch",
		})
		require.NoError(t, err)
		s.handler.executingTasks[1] = l0

		m1, err := s.handler.newCompactionTask(&datapb.CompactionTask{
			PlanID: 2, Type: datapb.CompactionType_ClusterMaintenanceCompaction,
			CollectionID: 1, PartitionID: 10, Channel: "ch",
			ClusterScope: &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 10, Channel: "ch", FieldId: 101},
		})
		require.NoError(t, err)
		m2SameScope, err := s.handler.newCompactionTask(&datapb.CompactionTask{
			PlanID: 3, Type: datapb.CompactionType_ClusterMaintenanceCompaction,
			CollectionID: 1, PartitionID: 10, Channel: "ch",
			ClusterScope: &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 10, Channel: "ch", FieldId: 101},
		})
		require.NoError(t, err)
		require.NoError(t, s.handler.queueTasks.Enqueue(m1))
		require.NoError(t, s.handler.queueTasks.Enqueue(m2SameScope))

		selected := s.handler.schedule()
		require.Len(t, selected, 1)
		require.Equal(t, int64(2), selected[0].GetTaskID())
		require.Equal(t, 1, s.handler.queueTasks.Len())
	})

	t.Run("Queued L0 pauses new AssignOnly shuffles while allowing private Sort", func(t *testing.T) {
		s := &CompactionPlanHandlerSuite{}
		s.SetT(t)
		s.SetupTest()
		s.handler.scheduler.(*globaltask.MockGlobalScheduler).EXPECT().Enqueue(mock.Anything).Maybe()

		// One AssignOnly shuffle is executing; an L0 is queued waiting for it.
		executingShuffle, err := s.handler.newCompactionTask(&datapb.CompactionTask{
			PlanID: 1, Type: datapb.CompactionType_ClusteringCompaction,
			AnalyzeMode: clusteringpb.AnalyzeMode_AssignOnly, ClusterAttempt: 1,
			CollectionID: 1, PartitionID: 10, Channel: "ch",
		})
		require.NoError(t, err)
		s.handler.executingTasks[1] = executingShuffle

		l0, err := s.handler.newCompactionTask(&datapb.CompactionTask{
			PlanID: 2, Type: datapb.CompactionType_Level0DeleteCompaction,
			CollectionID: 1, PartitionID: 10, Channel: "ch", CreateTs: 100,
		})
		require.NoError(t, err)
		newShuffle, err := s.handler.newCompactionTask(&datapb.CompactionTask{
			PlanID: 3, Type: datapb.CompactionType_ClusteringCompaction,
			AnalyzeMode: clusteringpb.AnalyzeMode_AssignOnly, ClusterAttempt: 1,
			CollectionID: 1, PartitionID: 10, Channel: "ch", CreateTs: 50,
		})
		require.NoError(t, err)
		require.NoError(t, s.handler.queueTasks.Enqueue(l0))
		require.NoError(t, s.handler.queueTasks.Enqueue(newShuffle))

		// New AssignOnly shuffle MUST pause while L0 is queued (no L0 starvation).
		require.Empty(t, s.handler.schedule())
		require.Equal(t, 2, s.handler.queueTasks.Len())

		// Once executing shuffle drains, L0 runs before the paused AssignOnly shuffle.
		delete(s.handler.executingTasks, 1)
		selected := s.handler.schedule()
		require.Len(t, selected, 1)
		require.Equal(t, int64(2), selected[0].GetTaskID())
	})
}

func TestGlobalRecoveryCheckpoints(t *testing.T) {
	for _, tc := range []struct {
		name  string
		group *model.SegmentChangeGroup
		want  datapb.CompactionTaskState
	}{
		{"await mapper", &model.SegmentChangeGroup{Cluster: &model.ClusterChangeState{AwaitingOutputs: true}}, datapb.CompactionTaskState_executing},
		{"await Sort", &model.SegmentChangeGroup{State: model.SegmentChangeStateStaged, Cluster: &model.ClusterChangeState{}}, datapb.CompactionTaskState_statistic},
		{"receipt durable", &model.SegmentChangeGroup{State: model.SegmentChangeStateStaged, Cluster: &model.ClusterChangeState{Finalized: true}}, datapb.CompactionTaskState_indexing},
		{"committed", &model.SegmentChangeGroup{State: model.SegmentChangeStateCommitted, Cluster: &model.ClusterChangeState{}}, datapb.CompactionTaskState_indexing},
		{"aborted", &model.SegmentChangeGroup{State: model.SegmentChangeStateAborted, Cluster: &model.ClusterChangeState{}}, datapb.CompactionTaskState_failed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mt := ctask.NewMockCompactionMeta(t)
			p := &datapb.CompactionTask{PlanID: 42, Type: datapb.CompactionType_ClusteringCompaction, AnalyzeMode: clusteringpb.AnalyzeMode_AssignOnly, ClusterAttempt: 1, State: datapb.CompactionTaskState_executing, InputSegments: []int64{1}}
			tc.group.Cluster.PublishedSnapshot = &clusteringpb.ClusterSnapshotRef{Version: 42}
			tc.group.NewSegmentIDs = []int64{3}
			tc.group.InitialSegmentIDs = []int64{2}
			mt.EXPECT().GetCompactionChangeGroup(p).Return(tc.group, nil)
			mt.EXPECT().SetSegmentsCompacting(mock.Anything, p.InputSegments, true)
			recovered, err := (&Inspector{meta: mt}).recoverCompactionTask(p)
			require.NoError(t, err)
			require.Equal(t, tc.want, recovered.GetTaskProto().GetState())
			if tc.group.Cluster.AwaitingOutputs {
				require.Empty(t, recovered.GetTaskProto().GetResultSegments())
			}
		})
	}
}

// A full queue of ordinary work must still let a verified private Sort finish
// its parent. A forged destination is retired without releasing its successor.
func TestGlobalSortDependencyBypassesQueueBudget(t *testing.T) {
	s := &CompactionPlanHandlerSuite{}
	s.SetT(t)
	s.SetupTest()
	s.handler.queueTasks = NewCompactionQueue(1, DefaultPrioritizer)
	s.handler.scheduler.(*globaltask.MockGlobalScheduler).EXPECT().Enqueue(mock.Anything).Return().Once()
	scope := &clusteringpb.ClusterScope{CollectionId: 4, PartitionId: 10, Channel: "ch", FieldId: 101}
	g := &model.SegmentChangeGroup{
		State:        model.SegmentChangeStateStaged,
		Source:       model.SegmentChangeSourceClustering,
		SourceJobID:  1,
		PartitionID:  10,
		CollectionID: 4,
		VChannel:     "ch",
		Cluster: &model.ClusterChangeState{
			Attempt:           3,
			CandidateSnapshot: &clusteringpb.ClusterSnapshotRef{Scope: scope},
			PendingSorts:      map[int64]model.SegmentChangeSortJob{3: {InputSegmentID: 20, OutputSegmentID: 21}},
		},
	}
	parent, err := s.handler.newCompactionTask(&datapb.CompactionTask{Type: datapb.CompactionType_ClusteringCompaction, AnalyzeMode: clusteringpb.AnalyzeMode_TrainAndAssign, ClusterAttempt: 3, PlanID: 1, PartitionID: 10, Channel: "ch"})
	require.NoError(t, err)
	s.handler.executingTasks[1] = parent
	outside, err := s.handler.newCompactionTask(&datapb.CompactionTask{Type: datapb.CompactionType_SortCompaction, PlanID: 2, PartitionID: 10, Channel: "ch"})
	require.NoError(t, err)
	require.NoError(t, s.handler.submitTask(outside))
	child := &datapb.CompactionTask{Type: datapb.CompactionType_SortCompaction, PlanID: 3, CollectionID: 4, PartitionID: 10, Channel: "ch", InputSegments: []int64{20}, PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 21, End: 22}, ClusterOwnerPlanId: 1, ClusterAttempt: 3}
	mt := ctask.NewMockCompactionMeta(t)
	mt.EXPECT().GetSegmentChangeGroupBySegmentID(mock.Anything, int64(20)).Return(g)
	mt.EXPECT().SegmentChangeL0Channels(mock.Anything).Return(nil)
	s.handler.meta = mt
	job, err := s.handler.newCompactionTask(child)
	require.NoError(t, err)
	impostor := proto.Clone(child).(*datapb.CompactionTask)
	impostor.PreAllocatedSegmentIDs.Begin = 99
	bad, err := s.handler.newCompactionTask(impostor)
	require.NoError(t, err)
	require.ErrorIs(t, s.handler.submitTask(bad), errFull)
	require.NoError(t, s.handler.submitTask(job))
	require.Equal(t, []ctask.CompactionTask{job}, s.handler.schedule())
	require.Equal(t, 1, s.handler.queueTasks.Len())
}

func queuedClusterPlan(id int64, part int64) *datapb.CompactionTask {
	return &datapb.CompactionTask{PlanID: id, TriggerID: id, InputSegments: []int64{id}, CollectionID: 1,
		PartitionID: part, Channel: "ch", Type: datapb.CompactionType_ClusteringCompaction,
		AnalyzeMode: clusteringpb.AnalyzeMode_TrainAndAssign, ClusterAttempt: 1,
		State: datapb.CompactionTaskState_pipelining, CreateTs: uint64(id)}
}

func clearClusterMode(p *datapb.CompactionTask, kind datapb.CompactionType) {
	p.Type = kind
	if kind != datapb.CompactionType_ClusteringCompaction {
		p.AnalyzeMode = clusteringpb.AnalyzeMode_AnalyzeModeUnspecified
		p.ClusterAttempt = 0
	}
}

func TestConcurrentGlobalProducerAdmission(t *testing.T) {
	s := &CompactionPlanHandlerSuite{}
	s.SetT(t)
	s.SetupTest()
	s.mockMeta.EXPECT().ValidateSegmentStateBeforeCompleteCompactionMutation(mock.Anything).Return(nil)
	s.mockMeta.EXPECT().CheckAndSetSegmentsCompacting(mock.Anything, mock.Anything).Return(true, true)
	start := make(chan struct{})
	results := make(chan error, 12)
	for id := int64(1); id <= 12; id++ {
		go func() {
			<-start
			results <- s.handler.EnqueueCompaction(queuedClusterPlan(id, 42))
		}()
	}
	close(start)
	winners := 0
	for range 12 {
		if err := <-results; err == nil {
			winners++
		} else {
			require.ErrorIs(t, err, merr.ErrCompactionPlanConflict)
		}
	}
	require.Equal(t, 1, winners)
	s.mockMeta.AssertNumberOfCalls(t, "CheckAndSetSegmentsCompacting", 1)
	require.NoError(t, s.handler.EnqueueCompaction(queuedClusterPlan(13, 43)))
}

func TestWaitingGlobalProducerDrainsWriters(t *testing.T) {
	s := &CompactionPlanHandlerSuite{}
	s.SetT(t)
	s.SetupTest()
	s.handler.scheduler.(*globaltask.MockGlobalScheduler).EXPECT().Enqueue(mock.Anything).Maybe()
	add := func(id, part int64, kind datapb.CompactionType) ctask.CompactionTask {
		p := queuedClusterPlan(id, part)
		clearClusterMode(p, kind)
		job, err := s.handler.newCompactionTask(p)
		require.NoError(t, err)
		require.NoError(t, s.handler.queueTasks.Enqueue(job))
		return job
	}
	old := add(1, 42, datapb.CompactionType_SortCompaction)
	require.Equal(t, []ctask.CompactionTask{old}, s.handler.schedule())
	producer := add(2, 42, datapb.CompactionType_ClusteringCompaction)
	for id := int64(3); id < 9; id++ {
		add(id, 42, datapb.CompactionType_SortCompaction)
		add(id+100, 42, datapb.CompactionType_MixCompaction)
		other := add(id+200, 43, datapb.CompactionType_SortCompaction)
		require.Equal(t, []ctask.CompactionTask{other}, s.handler.schedule())
		delete(s.handler.executingTasks, other.GetTaskID())
	}
	delete(s.handler.executingTasks, old.GetTaskID())
	require.Equal(t, []ctask.CompactionTask{producer}, s.handler.schedule())
	delete(s.handler.executingTasks, producer.GetTaskID())
	require.Len(t, s.handler.schedule(), 12)
}

func TestReloadCoalescesUnstartedGlobalProducers(t *testing.T) {
	s := &CompactionPlanHandlerSuite{}
	s.SetT(t)
	s.SetupTest()
	s.mockMeta.EXPECT().ValidateSegmentStateBeforeCompleteCompactionMutation(mock.Anything).Return(nil)
	s.mockMeta.EXPECT().CheckAndSetSegmentsCompacting(mock.Anything, mock.Anything).Return(true, true)
	for _, id := range []int64{9, 6, 8} {
		s.compactionTaskMeta.SaveCompactionTaskMemory(queuedClusterPlan(id, 42))
	}
	require.NoError(t, s.handler.LoadMeta())
	require.Equal(t, 1, s.handler.queueTasks.Len())
	require.NotNil(t, s.handler.getCompactionTask(6))
	s.mockMeta.AssertNumberOfCalls(t, "CheckAndSetSegmentsCompacting", 1)
	require.ErrorIs(t, s.handler.EnqueueCompaction(queuedClusterPlan(10, 42)), merr.ErrCompactionPlanConflict)
	require.NoError(t, s.handler.EnqueueCompaction(queuedClusterPlan(11, 43)))
	for _, id := range []int64{8, 9} {
		require.Equal(t, datapb.CompactionTaskState_cleaned, s.compactionTaskMeta.GetCompactionTasksByTriggerID(id)[0].GetState())
	}
}

func TestGlobalAdmissionAcrossExecutionCleanupAndQueueFull(t *testing.T) {
	s := &CompactionPlanHandlerSuite{}
	s.SetT(t)
	s.SetupTest()
	s.handler.queueTasks = NewCompactionQueue(1, DefaultPrioritizer)
	s.mockMeta.EXPECT().ValidateSegmentStateBeforeCompleteCompactionMutation(mock.Anything).Return(nil)
	s.mockMeta.EXPECT().CheckAndSetSegmentsCompacting(mock.Anything, mock.Anything).Return(true, true)
	s.mockMeta.EXPECT().SetSegmentsCompacting(mock.Anything, []int64{1}, false).Once()
	s.handler.scheduler.(*globaltask.MockGlobalScheduler).EXPECT().Enqueue(mock.Anything).Once()
	first, next := queuedClusterPlan(1, 42), queuedClusterPlan(2, 42)
	require.NoError(t, s.handler.EnqueueCompaction(first))
	require.ErrorIs(t, s.handler.EnqueueCompaction(queuedClusterPlan(3, 43)), errFull)
	require.False(t, s.compactionTaskMeta.HasClusterProducer(43, "ch"))
	require.Empty(t, s.compactionTaskMeta.GetCompactionTasksByTriggerID(3))
	running := s.handler.schedule()
	require.Len(t, running, 1)
	require.ErrorIs(t, s.handler.EnqueueCompaction(next), merr.ErrCompactionPlanConflict)
	running[0].SetTask(running[0].ShadowClone(ctask.SetState(datapb.CompactionTaskState_completed)))
	require.NoError(t, s.handler.checkCompaction())
	require.Contains(t, s.handler.cleaningTasks, int64(1))
	require.ErrorIs(t, s.handler.EnqueueCompaction(next), merr.ErrCompactionPlanConflict)
	s.handler.cleanFailedTasks()
	require.Empty(t, s.handler.cleaningTasks)
	require.NoError(t, s.handler.EnqueueCompaction(next))
}

func TestGlobalStageDependencyDrainsFullQueue(t *testing.T) {
	s := &CompactionPlanHandlerSuite{}
	s.SetT(t)
	s.SetupTest()
	s.handler.queueTasks = NewCompactionQueue(2, DefaultPrioritizer)
	s.mockMeta.EXPECT().ValidateSegmentStateBeforeCompleteCompactionMutation(mock.Anything).Return(nil)
	s.mockMeta.EXPECT().CheckAndSetSegmentsCompacting(mock.Anything, mock.Anything).Return(true, true)
	s.handler.scheduler.(*globaltask.MockGlobalScheduler).EXPECT().Enqueue(mock.Anything).Maybe()
	parent := queuedClusterPlan(1, 42)
	clearClusterMode(parent, datapb.CompactionType_MixCompaction)
	parent.State = datapb.CompactionTaskState_meta_saved
	parent.ResultSegments = []int64{77}
	prior, err := s.handler.newCompactionTask(parent)
	require.NoError(t, err)
	s.handler.executingTasks[1] = prior

	enqueue := func(id, input int64) {
		p := queuedClusterPlan(id, 42)
		clearClusterMode(p, datapb.CompactionType_SortCompaction)
		p.InputSegments = []int64{input}
		require.NoError(t, s.handler.EnqueueCompaction(p))
	}
	require.NoError(t, s.handler.EnqueueCompaction(queuedClusterPlan(2, 42)))
	enqueue(3, 88)
	enqueue(4, 77)
	require.Equal(t, 3, s.handler.queueTasks.Len())
	child := s.handler.schedule()
	require.Len(t, child, 1)
	require.Equal(t, int64(4), child[0].GetTaskID())
	delete(s.handler.executingTasks, 1)
	delete(s.handler.executingTasks, 4)
	running := s.handler.schedule()
	require.Len(t, running, 1)
	require.Equal(t, int64(2), running[0].GetTaskID())
}

func TestGlobalProducerAndL0UseAdmissionOrder(t *testing.T) {
	s := &CompactionPlanHandlerSuite{}
	s.SetT(t)
	s.SetupTest()
	s.handler.scheduler.(*globaltask.MockGlobalScheduler).EXPECT().Enqueue(mock.Anything).Maybe()
	// The heap uses PlanID here. The later producer has the smallest PlanID.
	for _, spec := range []struct {
		id, part int64
		ts       uint64
		kind     datapb.CompactionType
	}{
		{5, 1, 100, datapb.CompactionType_ClusteringCompaction},
		{1, 2, 300, datapb.CompactionType_ClusteringCompaction},
		{8, 1, 200, datapb.CompactionType_Level0DeleteCompaction},
		{2, 2, 400, datapb.CompactionType_MixCompaction},
	} {
		p := queuedClusterPlan(spec.id, spec.part)
		clearClusterMode(p, spec.kind)
		p.CreateTs = spec.ts
		job, err := s.handler.newCompactionTask(p)
		require.NoError(t, err)
		require.NoError(t, s.handler.queueTasks.Enqueue(job))
	}
	for _, want := range []int64{5, 8, 1, 2} {
		selected := s.handler.schedule()
		require.Len(t, selected, 1)
		require.Equal(t, want, selected[0].GetTaskID())
		delete(s.handler.executingTasks, want)
	}
}

type publishedClusterOwners struct {
	*ctask.MockCompactionMeta
	owners []meta.ClusterCompactionOwner
}

func (m publishedClusterOwners) ActiveClusterCompactionOwners() []meta.ClusterCompactionOwner {
	return m.owners
}

func TestRecoveryPrioritizesPublishedProducerBeforeOlderWaiterAndL0(t *testing.T) {
	s := &CompactionPlanHandlerSuite{}
	s.SetT(t)
	s.SetupTest()
	mt := ctask.NewMockCompactionMeta(t)
	s.handler.meta = publishedClusterOwners{mt, []meta.ClusterCompactionOwner{{PlanID: 9, PartitionID: 42, Channel: "ch"}}}
	waiter, winner := queuedClusterPlan(6, 42), queuedClusterPlan(9, 42)
	g := &model.SegmentChangeGroup{Cluster: &model.ClusterChangeState{PublishedSnapshot: &clusteringpb.ClusterSnapshotRef{Version: 9}, AwaitingOutputs: true}}
	mt.EXPECT().GetCompactionChangeGroup(waiter).Return(nil, nil)
	mt.EXPECT().GetCompactionChangeGroup(winner).Return(g, nil)
	mt.EXPECT().SetSegmentsCompacting(mock.Anything, winner.InputSegments, true).Once()
	mt.EXPECT().SegmentChangeL0Channels(mock.Anything).Return(nil)
	s.handler.scheduler.(*globaltask.MockGlobalScheduler).EXPECT().Enqueue(mock.Anything).Once()
	s.compactionTaskMeta.SaveCompactionTaskMemory(waiter)
	s.compactionTaskMeta.SaveCompactionTaskMemory(winner)
	require.NoError(t, s.handler.LoadMeta())
	require.Equal(t, 1, s.handler.queueTasks.Len())
	require.Equal(t, datapb.CompactionTaskState_cleaned, s.compactionTaskMeta.GetCompactionTasksByTriggerID(6)[0].GetState())
	l0 := queuedClusterPlan(1, 42)
	clearClusterMode(l0, datapb.CompactionType_Level0DeleteCompaction)
	job, err := s.handler.newCompactionTask(l0)
	require.NoError(t, err)
	require.NoError(t, s.handler.queueTasks.Enqueue(job))
	jobs := s.handler.schedule()
	require.Len(t, jobs, 1)
	require.Equal(t, int64(9), jobs[0].GetTaskID())
}

func TestGlobalAdmissionSaveFailureReleasesInputsAndSlot(t *testing.T) {
	s := &CompactionPlanHandlerSuite{}
	s.SetT(t)
	s.SetupTest()
	first := queuedClusterPlan(1, 42)
	catalog := mocks.NewDataCoordCatalog(t)
	writeErr := fmt.Errorf("catalog unavailable")
	catalog.EXPECT().SaveCompactionTask(mock.Anything, mock.Anything).Return(writeErr).Once()
	catalog.EXPECT().SaveCompactionTask(mock.Anything, mock.Anything).Return(nil).Once()
	s.handler.compactionTaskMeta = ctask.NewCompactionTaskMetaOverCatalog(catalog)
	s.handler.queueTasks = NewCompactionQueue(1, DefaultPrioritizer)
	s.mockMeta.EXPECT().ValidateSegmentStateBeforeCompleteCompactionMutation(mock.Anything).Return(nil)
	s.mockMeta.EXPECT().CheckAndSetSegmentsCompacting(mock.Anything, mock.Anything).Return(true, true)
	s.mockMeta.EXPECT().SetSegmentsCompacting(mock.Anything, first.InputSegments, false).Once()
	require.ErrorIs(t, s.handler.EnqueueCompaction(first), writeErr)
	require.False(t, s.handler.compactionTaskMeta.HasClusterProducer(42, "ch"))
	require.Equal(t, 0, s.handler.queueTasks.Len())
	require.NoError(t, s.handler.EnqueueCompaction(queuedClusterPlan(2, 42)))
	require.Equal(t, 1, s.handler.queueTasks.Len())
}

func TestRecoveryRejectsConflictingDispatchedProducers(t *testing.T) {
	s := &CompactionPlanHandlerSuite{}
	s.SetT(t)
	s.SetupTest()
	for _, id := range []int64{1, 2} {
		p := queuedClusterPlan(id, 42)
		p.State, p.NodeID = datapb.CompactionTaskState_executing, id
		s.compactionTaskMeta.SaveCompactionTaskMemory(p)
	}
	require.ErrorIs(t, s.handler.LoadMeta(), merr.ErrDataIntegrity)
	require.Zero(t, s.handler.queueTasks.Len())
	require.Empty(t, s.handler.executingTasks)
	s.mockMeta.AssertNotCalled(t, "CheckAndSetSegmentsCompacting", mock.Anything, mock.Anything)
}

func TestGlobalReadyProducerCannotBeDisplacedDuringSchedule(t *testing.T) {
	s := &CompactionPlanHandlerSuite{}
	s.SetT(t)
	s.SetupTest()
	key := Params.DataCoordCfg.CompactionTaskPrioritizer.Key
	old := getPrioritizerName()
	Params.Save(key, "default")
	t.Cleanup(func() { Params.Save(key, old) })
	add := func(id, part int64, ts uint64, kind datapb.CompactionType) ctask.CompactionTask {
		p := queuedClusterPlan(id, part)
		clearClusterMode(p, kind)
		p.CreateTs = ts
		job, err := s.handler.newCompactionTask(p)
		require.NoError(t, err)
		require.NoError(t, s.handler.queueTasks.Enqueue(job))
		return job
	}
	unrelated := add(1, 43, 1, datapb.CompactionType_SortCompaction)
	producer := add(10, 42, 10, datapb.CompactionType_ClusteringCompaction)
	s.handler.scheduler.(*globaltask.MockGlobalScheduler).EXPECT().Enqueue(unrelated).Run(func(globaltask.Task) {
		// This later submission takes the second heap pop in the pass.
		add(2, 42, 20, datapb.CompactionType_SortCompaction)
	}).Once()
	s.handler.scheduler.(*globaltask.MockGlobalScheduler).EXPECT().Enqueue(producer).Maybe()
	jobs := s.handler.schedule()
	require.Len(t, jobs, 2)
	require.Equal(t, unrelated.GetTaskID(), jobs[0].GetTaskID())
	require.Equal(t, producer.GetTaskID(), jobs[1].GetTaskID())
	require.Equal(t, 1, s.handler.queueTasks.Len())
}
