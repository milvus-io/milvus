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

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/analyze"
	ctask "github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/partitionstats"
	globaltask "github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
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

type blockedRecoveryMeta struct {
	meta.CompactionMeta
}

func (blockedRecoveryMeta) GetCompactionChangeGroup(*datapb.CompactionTask) (*model.SegmentChangeGroup, error) {
	return nil, nil
}

func (blockedRecoveryMeta) ValidateSegmentStateBeforeCompleteCompactionMutation(*datapb.CompactionTask) error {
	return merr.WrapErrCompactionBlocked("batch snapshot active")
}

func (blockedRecoveryMeta) ReserveGroupSort(*datapb.CompactionTask) bool {
	return false
}

func (blockedRecoveryMeta) CheckAndSetSegmentsCompacting(context.Context, []int64) (bool, bool) {
	return true, true
}

func TestLoadMetaRetainsTaskBlockedBySnapshotBarrier(t *testing.T) {
	taskMeta := ctask.NewCompactionTaskMetaOverCatalog(nil)
	plan := &datapb.CompactionTask{
		PlanID: 11, CollectionID: 100, Type: datapb.CompactionType_MixCompaction,
		State: datapb.CompactionTaskState_pipelining, InputSegments: []int64{1}, CreateTs: 123, StartTime: 45,
	}
	taskMeta.SaveCompactionTaskMemory(plan)
	inspector := &Inspector{
		meta: blockedRecoveryMeta{}, compactionTaskMeta: taskMeta, stopCh: make(chan struct{}),
		queueTasks: NewCompactionQueue(8, func(ctask.CompactionTask) int { return 0 }),
	}
	defer inspector.Stop()
	require.NoError(t, inspector.LoadMeta())
	require.Equal(t, 1, inspector.queueTasks.Len(), "temporary snapshot barrier during restart must retain durable compaction task")
}

type blockedSnapshotCollection struct {
	meta.CompactionProtection
	collectionID int64
}

func (b blockedSnapshotCollection) IsCollectionCompactionBlocked(id int64) bool {
	return id == b.collectionID
}

type noopGlobalScheduler struct {
	globaltask.GlobalScheduler
	enqueued []globaltask.Task
}

func (s *noopGlobalScheduler) Enqueue(t globaltask.Task) {
	s.enqueued = append(s.enqueued, t)
}

func loadClusteringTestMeta(t *testing.T, catalog metastore.GenericCatalog) *meta.Meta {
	t.Helper()
	m, err := meta.NewMeta(t.Context(), catalog, nil, meta.NewMetaStoreWithCollections(catalog, 10), nil, meta.NoDomainMetas)
	require.NoError(t, err)
	t.Cleanup(m.CloseManifestCommitExecutor)
	return m
}

func restartClusteringInspector(t *testing.T, m *meta.Meta) (*Inspector, *noopGlobalScheduler) {
	t.Helper()
	tasks, err := ctask.NewCompactionTaskMeta(t.Context(), m.Catalog)
	require.NoError(t, err)
	sched := &noopGlobalScheduler{}
	inspector := &Inspector{
		meta: m, compactionTaskMeta: tasks, scheduler: sched, stopCh: make(chan struct{}),
		executingTasks: make(map[int64]ctask.CompactionTask),
		queueTasks:     NewCompactionQueue(8, func(ctask.CompactionTask) int { return 0 }),
	}
	t.Cleanup(inspector.Stop)
	require.NoError(t, inspector.LoadMeta())
	inspector.stopWg.Wait()
	return inspector, sched
}

func TestDirectClustering_DDLRetiresUnpublishedResults(t *testing.T) {
	enabled := &Params.DataCoordCfg.SegmentChangeEnabled
	previous := enabled.SwapTempValue("false")
	t.Cleanup(func() { enabled.SwapTempValue(previous) })

	for _, ddl := range []struct {
		name   string
		retire func(context.Context, *meta.Meta) error
	}{
		{"TruncateCollection", func(ctx context.Context, m *meta.Meta) error {
			return m.TruncateChannelByTime(ctx, "ch-1", 100)
		}},
		{"DropPartition", func(ctx context.Context, m *meta.Meta) error {
			return m.DropPartitionSegmentsInChannel(ctx, "ch-1", []int64{1})
		}},
		{"DropCollection", func(ctx context.Context, m *meta.Meta) error {
			return m.UpdateDropChannelSegmentInfo(ctx, "ch-1", nil)
		}},
	} {
		for _, tc := range []struct {
			name    string
			state   datapb.CompactionTaskState
			barrier bool
		}{
			{"cleanup", datapb.CompactionTaskState_failed, false},
			{"timeout", datapb.CompactionTaskState_timeout, false},
			{"restart", datapb.CompactionTaskState_indexing, false},
			{"restart_with_barrier", datapb.CompactionTaskState_indexing, true},
		} {
			t.Run(ddl.name+"/"+tc.name, func(t *testing.T) {
				ctx := t.Context()
				catalog := datacoord.NewCatalog(meta.NewMetaMemoryKV(), "")
				m := loadClusteringTestMeta(t, catalog)
				for _, id := range []int64{100, 200} {
					require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
						ID: id, CollectionID: 10, PartitionID: 1, InsertChannel: "ch-1",
						State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L2, NumOfRows: 10,
						CreatedByCompaction: id == 200, IsInvisible: id == 200,
					})))
				}
				plan := &datapb.CompactionTask{
					PlanID: 99, TriggerID: 1, CollectionID: 10, PartitionID: 1, Channel: "ch-1",
					Type: datapb.CompactionType_ClusteringCompaction, State: datapb.CompactionTaskState_indexing,
					InputSegments: []int64{100}, ResultSegments: []int64{200},
					PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 200, End: 201},
				}
				tasks := ctask.NewCompactionTaskMetaOverCatalog(catalog)
				require.NoError(t, tasks.SaveCompactionTask(ctx, plan))
				require.NoError(t, ddl.retire(ctx, m))
				require.Equal(t, commonpb.SegmentState_Dropped, m.GetSegment(ctx, 100).GetState())
				require.Equal(t, commonpb.SegmentState_Dropped, m.GetSegment(ctx, 200).GetState())

				if tc.state == datapb.CompactionTaskState_indexing {
					m = loadClusteringTestMeta(t, catalog)
					if tc.barrier {
						m.CompactionProtection = blockedSnapshotCollection{collectionID: 10}
					}
					inspector, sched := restartClusteringInspector(t, m)
					require.Empty(t, sched.enqueued)
					require.Empty(t, inspector.executingTasks)
					require.Zero(t, inspector.queueTasks.Len())
					require.Empty(t, inspector.compactionTaskMeta.GetCompactionTasks())
				} else {
					stats, err := partitionstats.NewPartitionStatsMeta(ctx, catalog)
					require.NoError(t, err)
					analysis, err := analyze.NewAnalyzeMeta(ctx, catalog)
					require.NoError(t, err)
					cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
					cleaner := partitionstats.NewPartitionStatsCleaner(cm, catalog, analysis, stats)
					task := ctask.NewClusteringCompactionTask(plan, nil, m, tasks, nil, analysis, stats, cleaner, nil, nil, nil)
					require.NoError(t, task.UpdateAndSaveTaskMeta(ctask.SetState(tc.state)))
					require.True(t, task.Clean())
					require.Equal(t, datapb.CompactionTaskState_cleaned, task.GetTaskProto().GetState())
					require.Equal(t, tc.state, task.GetTaskProto().GetTerminalState())
				}

				output := loadClusteringTestMeta(t, catalog).GetSegment(ctx, 200)
				require.NotNil(t, output)
				require.Equal(t, commonpb.SegmentState_Dropped, output.GetState())
				require.Equal(t, datapb.SegmentLevel_L2, output.GetLevel())
				require.True(t, output.GetIsInvisible())
				require.Zero(t, output.GetPartitionStatsVersion())
				infos, err := metastore.ListValues[*datapb.PartitionStatsInfo](ctx, catalog, metastore.PartitionStatsInfoType, nil)
				require.NoError(t, err)
				require.Empty(t, infos)
				version, err := metastore.GetCurrentPartitionStatsVersion(ctx, catalog, 10, 1, "ch-1")
				require.NoError(t, err)
				require.Zero(t, version)
			})
		}
	}
}

func TestRecoverCompactionTask_MixBehindSnapshotBarrier(t *testing.T) {
	ctx := t.Context()
	m, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	for _, id := range []int64{100, 101, 102} {
		require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: id, CollectionID: 10, PartitionID: 1, InsertChannel: "ch-1", State: commonpb.SegmentState_Flushed,
		})))
	}
	require.NoError(t, m.SetState(ctx, 100, commonpb.SegmentState_Dropped))
	m.CompactionProtection = blockedSnapshotCollection{collectionID: 10}
	inspector := &Inspector{meta: m}
	obsolete := &datapb.CompactionTask{
		PlanID: 99, CollectionID: 10, PartitionID: 1, Channel: "ch-1",
		Type: datapb.CompactionType_MixCompaction, State: datapb.CompactionTaskState_executing,
		InputSegments: []int64{100, 101},
	}
	live := proto.Clone(obsolete).(*datapb.CompactionTask)
	live.PlanID = 1000
	live.InputSegments = []int64{101, 102}

	_, err = inspector.recoverCompactionTask(obsolete)
	require.ErrorIs(t, err, merr.ErrSegmentNotFound)
	require.False(t, m.GetSegment(ctx, 101).IsCompacting)

	_, err = inspector.recoverCompactionTask(live)
	require.NoError(t, err)
	require.True(t, m.GetSegment(ctx, 101).IsCompacting)
}

func TestRecoverCompactionTask_UnpublishedClusteringBehindSnapshotBarrier(t *testing.T) {
	ctx := t.Context()
	m, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	for _, id := range []int64{100, 200} {
		require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: id, CollectionID: 10, PartitionID: 1, State: commonpb.SegmentState_Flushed, IsInvisible: id == 200,
		})))
	}
	m.CompactionProtection = blockedSnapshotCollection{collectionID: 10}
	plan := &datapb.CompactionTask{
		PlanID: 99, CollectionID: 10, PartitionID: 1, Channel: "ch-1",
		Type: datapb.CompactionType_ClusteringCompaction, State: datapb.CompactionTaskState_indexing,
		InputSegments: []int64{100}, ResultSegments: []int64{200},
	}
	inspector := &Inspector{meta: m}
	// A legacy plan marked failed on reload must stay on its compatibility path.
	legacy := proto.Clone(plan).(*datapb.CompactionTask)
	legacy.State = datapb.CompactionTaskState_failed
	published, err := inspector.reconcilePartialClusteringPublish(legacy)
	require.NoError(t, err)
	require.False(t, published)

	// The barrier defers a live plan, but cannot mask an obsolete input.
	_, err = inspector.recoverCompactionTask(plan)
	require.NoError(t, err)
	m.SetSegmentsCompacting(ctx, plan.GetInputSegments(), false)
	require.NoError(t, m.SetState(ctx, 100, commonpb.SegmentState_Dropped))
	_, err = inspector.recoverCompactionTask(plan)
	require.ErrorIs(t, err, merr.ErrSegmentNotFound)
	require.True(t, m.GetSegment(ctx, 200).GetIsInvisible())
}

func TestLoadMetaResumesClusteringRetirements(t *testing.T) {
	for _, tc := range []struct {
		name    string
		results []int64
	}{
		{"missing sibling before visible output", []int64{202, 200, 201}},
		{"only published output already compacted", []int64{203, 201}},
		{"zero rows", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			catalog := datacoord.NewCatalog(meta.NewMetaMemoryKV(), "")
			m := loadClusteringTestMeta(t, catalog)
			for _, id := range append([]int64{100, 101}, tc.results...) {
				if id == 202 {
					continue // Already collected.
				}
				seg := &datapb.SegmentInfo{
					ID: id, CollectionID: 10, PartitionID: 1, InsertChannel: "ch-1",
					State: commonpb.SegmentState_Flushed, NumOfRows: 10, CreatedByCompaction: id >= 200,
				}
				switch {
				case id == 200:
					seg.PartitionStatsVersion = 99
				case id == 201:
					seg.IsInvisible = true
				case id == 203 || (id == 100 && len(tc.results) == 0):
					seg.State, seg.Compacted, seg.PartitionStatsVersion = commonpb.SegmentState_Dropped, true, 99
				}
				require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(seg)))
			}
			plan := &datapb.CompactionTask{
				PlanID: 99, TriggerID: 1, CollectionID: 10, PartitionID: 1, Channel: "ch-1",
				Type: datapb.CompactionType_ClusteringCompaction, State: datapb.CompactionTaskState_indexing,
				InputSegments: []int64{100, 101}, ResultSegments: tc.results,
				PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 200, End: 204},
			}
			require.NoError(t, ctask.NewCompactionTaskMetaOverCatalog(catalog).SaveCompactionTask(ctx, plan))

			m = loadClusteringTestMeta(t, catalog)
			m.CompactionProtection = blockedSnapshotCollection{collectionID: 10}
			inspector, _ := restartClusteringInspector(t, m)
			reloaded := loadClusteringTestMeta(t, catalog)
			for _, id := range plan.InputSegments {
				require.Equal(t, commonpb.SegmentState_Dropped, reloaded.GetSegment(ctx, id).GetState())
			}
			if len(tc.results) == 0 {
				require.Contains(t, inspector.executingTasks, plan.PlanID)
				require.Equal(t, plan.PlanID, reloaded.GetSegment(ctx, 101).GetPartitionStatsVersion())
			} else {
				require.Empty(t, inspector.executingTasks)
				require.Empty(t, inspector.compactionTaskMeta.GetCompactionTasks())
				require.False(t, reloaded.GetSegment(ctx, 201).GetIsInvisible())
				require.Equal(t, plan.PlanID, reloaded.GetSegment(ctx, 201).GetPartitionStatsVersion())
			}
			version, err := metastore.GetCurrentPartitionStatsVersion(ctx, catalog, 10, 1, "ch-1")
			require.NoError(t, err)
			require.Zero(t, version)
		})
	}
}

func TestLoadMetaReconcilesPartialDirectClusteringPublishBeforeSnapshot(t *testing.T) {
	for _, tc := range []struct {
		name    string
		state   datapb.CompactionTaskState
		barrier bool
	}{
		{"without_snapshot_barrier", datapb.CompactionTaskState_indexing, false},
		{"with_active_snapshot_barrier", datapb.CompactionTaskState_indexing, true},
		{"failed_during_cleanup", datapb.CompactionTaskState_failed, true},
		{"timeout_during_cleanup", datapb.CompactionTaskState_timeout, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			m, err := meta.NewMemoryMeta(t)
			require.NoError(t, err)
			// Simulate crash between clustering output chunks: output 200 is already
			// visible, output 201 is still invisible, and inputs 100 & 101 remain live.
			require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
				ID: 100, CollectionID: 10, PartitionID: 1, State: commonpb.SegmentState_Flushed,
			})))
			require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
				ID: 101, CollectionID: 10, PartitionID: 1, State: commonpb.SegmentState_Flushed,
			})))
			require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
				ID: 200, CollectionID: 10, PartitionID: 1, State: commonpb.SegmentState_Flushed,
				CreatedByCompaction: true, IsInvisible: false, PartitionStatsVersion: 99,
			})))
			require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
				ID: 201, CollectionID: 10, PartitionID: 1, State: commonpb.SegmentState_Flushed,
				CreatedByCompaction: true, IsInvisible: true,
			})))
			if tc.barrier {
				// An active batch snapshot barrier is already recovered before LoadMeta runs.
				m.CompactionProtection = blockedSnapshotCollection{collectionID: 10}
			}

			taskMeta := ctask.NewCompactionTaskMetaOverCatalog(nil)
			plan := &datapb.CompactionTask{
				PlanID:                 99,
				CollectionID:           10,
				PartitionID:            1,
				Type:                   datapb.CompactionType_ClusteringCompaction,
				State:                  tc.state,
				InputSegments:          []int64{100, 101},
				ResultSegments:         []int64{200, 201},
				PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 200, End: 202},
				CreateTs:               123,
				StartTime:              45,
			}
			taskMeta.SaveCompactionTaskMemory(plan)

			sched := &noopGlobalScheduler{}
			inspector := &Inspector{
				meta: m, compactionTaskMeta: taskMeta, scheduler: sched,
				executingTasks: make(map[int64]ctask.CompactionTask), stopCh: make(chan struct{}),
				queueTasks: NewCompactionQueue(8, func(ctask.CompactionTask) int { return 0 }),
			}
			defer inspector.Stop()
			require.NoError(t, inspector.LoadMeta())

			// Converge before serving snapshots, retaining the task's original
			// state for normal completion or cleanup.
			require.Contains(t, inspector.executingTasks, int64(99))
			require.Equal(t, tc.state, inspector.executingTasks[99].GetTaskProto().GetState())
			require.Len(t, sched.enqueued, 1)
			candidates := m.SnapshotCandidateSegments(10)
			gotIDs := make([]int64, 0, len(candidates))
			for _, seg := range candidates {
				gotIDs = append(gotIDs, seg.GetID())
			}
			require.ElementsMatch(t, []int64{200, 201}, gotIDs, "snapshot candidates after LoadMeta must contain only complete output generation")
			require.Equal(t, commonpb.SegmentState_Dropped, m.Segments.GetSegment(100).GetState())
			require.Equal(t, commonpb.SegmentState_Dropped, m.Segments.GetSegment(101).GetState())
		})
	}
}
