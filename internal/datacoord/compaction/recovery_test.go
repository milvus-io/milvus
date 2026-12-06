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
		{"GlobalTrain", datapb.CompactionType_ClusteringCompaction, clusteringpb.AnalyzeMode_VectorClusterTrain},
	}
	others := []taskSpec{
		{"Sort", datapb.CompactionType_SortCompaction, clusteringpb.AnalyzeMode_AnalyzeModeUnspecified},
		{"Mix", datapb.CompactionType_MixCompaction, clusteringpb.AnalyzeMode_AnalyzeModeUnspecified},
		{"BumpSchema", datapb.CompactionType_BumpSchemaVersionCompaction, clusteringpb.AnalyzeMode_AnalyzeModeUnspecified},
		{"L0", datapb.CompactionType_Level0DeleteCompaction, clusteringpb.AnalyzeMode_AnalyzeModeUnspecified},
		{"RestoreL0", datapb.CompactionType_RestoreLevel0DeleteCompaction, clusteringpb.AnalyzeMode_AnalyzeModeUnspecified},
		{"Clustering", datapb.CompactionType_ClusteringCompaction, clusteringpb.AnalyzeMode_AnalyzeModeUnspecified},
		{"ClusterShuffle", datapb.CompactionType_ClusterShuffleCompaction, clusteringpb.AnalyzeMode_AnalyzeModeUnspecified},
	}
	for _, parentSpec := range parents {
		for _, otherSpec := range others {
			for _, parentFirst := range []bool{true, false} {
				t.Run(fmt.Sprintf("%s/%s/parentFirst=%t", parentSpec.name, otherSpec.name, parentFirst), func(t *testing.T) {
					s := &CompactionPlanHandlerSuite{}
					s.SetT(t)
					s.SetupTest()
					parent := &datapb.CompactionTask{PlanID: 1, Type: parentSpec.kind, Channel: "ch", PartitionID: 10, AnalyzeMode: parentSpec.mode}
					other := &datapb.CompactionTask{PlanID: 2, Type: otherSpec.kind, Channel: "ch", PartitionID: 10, AnalyzeMode: otherSpec.mode}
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

func TestConcurrentClusterShuffleScheduling(t *testing.T) {
	t.Run("ClusterShuffle runs concurrently with ClusterShuffle and Mix", func(t *testing.T) {
		s := &CompactionPlanHandlerSuite{}
		s.SetT(t)
		s.SetupTest()
		s.handler.scheduler.(*globaltask.MockGlobalScheduler).EXPECT().Enqueue(mock.Anything).Maybe()

		sh1, err := s.handler.newCompactionTask(&datapb.CompactionTask{
			PlanID: 1, Type: datapb.CompactionType_ClusterShuffleCompaction,
			CollectionID: 1, PartitionID: 10, Channel: "ch",
		})
		require.NoError(t, err)
		s.handler.executingTasks[1] = sh1

		sh2, err := s.handler.newCompactionTask(&datapb.CompactionTask{
			PlanID: 2, Type: datapb.CompactionType_ClusterShuffleCompaction,
			CollectionID: 1, PartitionID: 10, Channel: "ch",
		})
		require.NoError(t, err)
		mix, err := s.handler.newCompactionTask(&datapb.CompactionTask{
			PlanID: 3, Type: datapb.CompactionType_MixCompaction,
			CollectionID: 1, PartitionID: 10, Channel: "ch",
		})
		require.NoError(t, err)
		require.NoError(t, s.handler.queueTasks.Enqueue(sh2))
		require.NoError(t, s.handler.queueTasks.Enqueue(mix))

		selected := s.handler.schedule()
		require.Len(t, selected, 2)
		require.Equal(t, 0, s.handler.queueTasks.Len())
	})

	t.Run("Queued L0 pauses new ClusterShuffle tasks", func(t *testing.T) {
		s := &CompactionPlanHandlerSuite{}
		s.SetT(t)
		s.SetupTest()
		s.handler.scheduler.(*globaltask.MockGlobalScheduler).EXPECT().Enqueue(mock.Anything).Maybe()

		executingShuffle, err := s.handler.newCompactionTask(&datapb.CompactionTask{
			PlanID: 1, Type: datapb.CompactionType_ClusterShuffleCompaction,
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
			PlanID: 3, Type: datapb.CompactionType_ClusterShuffleCompaction,
			CollectionID: 1, PartitionID: 10, Channel: "ch", CreateTs: 50,
		})
		require.NoError(t, err)
		require.NoError(t, s.handler.queueTasks.Enqueue(l0))
		require.NoError(t, s.handler.queueTasks.Enqueue(newShuffle))

		// New ClusterShuffle MUST pause while L0 is queued (no L0 starvation).
		require.Empty(t, s.handler.schedule())
		require.Equal(t, 2, s.handler.queueTasks.Len())

		// Once executing shuffle drains, L0 runs before the paused ClusterShuffle.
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
		{"staged", &model.SegmentChangeGroup{State: model.SegmentChangeStateStaged, Cluster: &model.ClusterChangeState{}}, datapb.CompactionTaskState_indexing},
		{"ready", &model.SegmentChangeGroup{State: model.SegmentChangeStateReady, Cluster: &model.ClusterChangeState{}}, datapb.CompactionTaskState_indexing},
		{"committed", &model.SegmentChangeGroup{State: model.SegmentChangeStateCommitted, Cluster: &model.ClusterChangeState{}}, datapb.CompactionTaskState_indexing},
		{"aborted", &model.SegmentChangeGroup{State: model.SegmentChangeStateAborted, Cluster: &model.ClusterChangeState{}}, datapb.CompactionTaskState_failed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mt := ctask.NewMockCompactionMeta(t)
			p := &datapb.CompactionTask{PlanID: 42, Type: datapb.CompactionType_ClusterShuffleCompaction, State: datapb.CompactionTaskState_executing, InputSegments: []int64{1}}
			tc.group.Cluster.PublishedSnapshot = &clusteringpb.ClusterSnapshotRef{Version: 42}
			tc.group.NewSegmentIDs = []int64{3}
			tc.group.InitialSegmentIDs = []int64{2}
			mt.EXPECT().GetCompactionChangeGroup(p).Return(tc.group, nil)
			mt.EXPECT().SetSegmentsCompacting(mock.Anything, p.InputSegments, true)
			recovered, err := (&Inspector{meta: mt}).recoverCompactionTask(p)
			require.NoError(t, err)
			require.Equal(t, tc.want, recovered.GetTaskProto().GetState())
		})
	}
}

func queuedClusterPlan(id int64, part int64) *datapb.CompactionTask {
	return &datapb.CompactionTask{PlanID: id, TriggerID: id, InputSegments: []int64{id}, CollectionID: 1,
		PartitionID: part, Channel: "ch", Type: datapb.CompactionType_ClusteringCompaction,
		AnalyzeMode: clusteringpb.AnalyzeMode_VectorClusterTrain,
		State:       datapb.CompactionTaskState_pipelining, CreateTs: uint64(id)}
}

func clearClusterMode(p *datapb.CompactionTask, kind datapb.CompactionType) {
	p.Type = kind
	if kind != datapb.CompactionType_ClusteringCompaction {
		p.AnalyzeMode = clusteringpb.AnalyzeMode_AnalyzeModeUnspecified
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

func TestGlobalAdmissionAcrossExecutionCleanupAndQueueFull(t *testing.T) {
	s := &CompactionPlanHandlerSuite{}
	s.SetT(t)
	s.SetupTest()
	s.handler.queueTasks = NewCompactionQueue(1, DefaultPrioritizer)
	s.mockCatalog.EXPECT().DropCompactionTask(mock.Anything, mock.Anything).Return(nil).Once()
	s.mockMeta.EXPECT().ValidateSegmentStateBeforeCompleteCompactionMutation(mock.Anything).Return(nil)
	s.mockMeta.EXPECT().CheckAndSetSegmentsCompacting(mock.Anything, mock.Anything).Return(true, true)
	s.mockMeta.EXPECT().SetSegmentsCompacting(mock.Anything, []int64{3}, false).Once()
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

func TestStagedClusterChildSortBypassesOwnerAndQueueCapacity(t *testing.T) {
	s := &CompactionPlanHandlerSuite{}
	s.SetT(t)
	s.SetupTest()
	s.handler.queueTasks = NewCompactionQueue(1, DefaultPrioritizer)
	mt := ctask.NewMockCompactionMeta(t)
	mt.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
	mt.EXPECT().ValidateSegmentStateBeforeCompleteCompactionMutation(mock.Anything).Return(nil).Maybe()
	mt.EXPECT().ReserveGroupSort(mock.Anything).Return(false).Maybe()
	mt.EXPECT().CheckAndSetSegmentsCompacting(mock.Anything, mock.Anything).Return(true, true).Maybe()
	mt.EXPECT().SegmentChangeL0Channels(mock.Anything).Return(nil).Maybe()
	s.handler.meta = mt
	s.handler.scheduler.(*globaltask.MockGlobalScheduler).EXPECT().Enqueue(mock.Anything).Maybe()

	// Exclusive cluster producer 1 is executing and owns a staged group with segment 77.
	ownerTask, err := s.handler.newCompactionTask(queuedClusterPlan(1, 42))
	require.NoError(t, err)
	s.handler.executingTasks[1] = ownerTask

	stagedGroup := &model.SegmentChangeGroup{
		GroupID:       1,
		SourceJobID:   1,
		State:         model.SegmentChangeStateStaged,
		NewSegmentIDs: []int64{77},
		Cluster:       &model.ClusterChangeState{},
	}
	mt.EXPECT().GetSegmentChangeGroupBySegmentID(mock.Anything, int64(77)).Return(stagedGroup).Maybe()
	mt.EXPECT().GetSegmentChangeGroupBySegmentID(mock.Anything, int64(88)).Return(nil).Maybe()

	// Fill queue capacity with an unrelated sort.
	unrelated := queuedClusterPlan(3, 42)
	clearClusterMode(unrelated, datapb.CompactionType_SortCompaction)
	unrelated.InputSegments = []int64{88}
	require.NoError(t, s.handler.EnqueueCompaction(unrelated))

	// Staged child sort bypasses capacity and runs while exclusive owner 1 is active.
	child := queuedClusterPlan(4, 42)
	clearClusterMode(child, datapb.CompactionType_SortCompaction)
	child.InputSegments = []int64{77}
	require.NoError(t, s.handler.EnqueueCompaction(child))
	require.Equal(t, 2, s.handler.queueTasks.Len())

	selected := s.handler.schedule()
	require.Len(t, selected, 1)
	require.Equal(t, int64(4), selected[0].GetTaskID())
	require.Equal(t, 1, s.handler.queueTasks.Len())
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
