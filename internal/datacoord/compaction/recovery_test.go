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
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/analyze"
	ctask "github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/partitionstats"
	globaltask "github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type recordingPartitionStatsCleaner struct {
	cleaned []*datapb.PartitionStatsInfo
}

func (r *recordingPartitionStatsCleaner) CleanPartitionStatsInfo(_ context.Context, info *datapb.PartitionStatsInfo) error {
	r.cleaned = append(r.cleaned, proto.Clone(info).(*datapb.PartitionStatsInfo))
	return nil
}

func TestNewCompactionTaskHasNoAdmissionSideEffects(t *testing.T) {
	inspector := &Inspector{} // No metadata/allocator is needed for construction.
	for _, kind := range []datapb.CompactionType{
		datapb.CompactionType_MixCompaction, datapb.CompactionType_SortCompaction,
		datapb.CompactionType_Level0DeleteCompaction,
		datapb.CompactionType_ClusterShuffleCompaction,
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
		datapb.CompactionType_ClusterShuffleCompaction,
		datapb.CompactionType_BumpSchemaVersionCompaction,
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
					if kind == datapb.CompactionType_ClusterShuffleCompaction {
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

func TestLoadMetaReseedsDeltaLedgerInflightForShuffleAndRoutineL2Mix(t *testing.T) {
	ctx := context.Background()
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	dv := dataview.NewManager(mt.Catalog, nil)
	mt.DataViewManager = dv

	ckField := &schemapb.FieldSchema{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true}
	schema := &schemapb.CollectionSchema{
		Name: "recover_cluster_coll",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			ckField,
		},
	}
	mt.AddCollection(&meta.CollectionInfo{
		ID:            10,
		Schema:        schema,
		Partitions:    []int64{20},
		VChannelNames: []string{"ch-1"},
	})
	scope := &clusteringpb.ClusterScope{CollectionId: 10, PartitionId: 20, Channel: "ch-1", FieldId: 101}

	for _, seg := range []*meta.SegmentInfo{
		meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 501, CollectionID: 10, PartitionID: 20, InsertChannel: "ch-1",
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, IsSorted: true, NumOfRows: 100,
			Binlogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 1, EntriesNum: 100}}}},
		}),
		meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 502, CollectionID: 10, PartitionID: 20, InsertChannel: "ch-1",
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L2, IsSorted: true, NumOfRows: 100,
			ClusterGroupId: 701, ClusterSnapshotVersion: 3,
			Binlogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 2, EntriesNum: 100}}}},
		}),
		meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 503, CollectionID: 10, PartitionID: 20, InsertChannel: "ch-1",
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L2, IsSorted: true, NumOfRows: 100,
			ClusterGroupId: 701, ClusterSnapshotVersion: 5,
			Binlogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 3, EntriesNum: 100}}}},
		}),
	} {
		require.NoError(t, mt.AddSegment(ctx, seg))
	}

	taskMeta, err := ctask.NewCompactionTaskMeta(ctx, mt.Catalog)
	require.NoError(t, err)

	shufflePlan := &datapb.CompactionTask{
		PlanID:             9001,
		Type:               datapb.CompactionType_ClusterShuffleCompaction,
		State:              datapb.CompactionTaskState_pipelining,
		CollectionID:       10,
		PartitionID:        20,
		Channel:            "ch-1",
		InputSegments:      []int64{501},
		Schema:             schema,
		ClusteringKeyField: ckField,
		PreAllocatedSegmentIDs: &datapb.IDRange{
			Begin: 6000,
			End:   6010,
		},
		RouteSnapshot: &clusteringpb.ClusterSnapshotRef{
			Scope:   scope,
			Version: 4,
			Path:    "files/cluster_snapshot/10/20/ch-1/101/1/4-att4/snapshot",
		},
	}
	routineL2MixPlan := &datapb.CompactionTask{
		PlanID:        9002,
		Type:          datapb.CompactionType_MixCompaction,
		State:         datapb.CompactionTaskState_pipelining,
		CollectionID:  10,
		PartitionID:   20,
		Channel:       "ch-1",
		InputSegments: []int64{502, 503},
		Schema:        schema,
		PreAllocatedSegmentIDs: &datapb.IDRange{
			Begin: 6100,
			End:   6105,
		},
	}
	taskMeta.SaveCompactionTaskMemory(shufflePlan)
	taskMeta.SaveCompactionTaskMemory(routineL2MixPlan)

	inspector := &Inspector{
		meta:               mt,
		compactionTaskMeta: taskMeta,
		executingTasks:     make(map[int64]ctask.CompactionTask),
		queueTasks:         NewCompactionQueue(8, DefaultPrioritizer),
		stopCh:             make(chan struct{}),
	}
	defer inspector.Stop()

	require.NoError(t, inspector.LoadMeta())
	// Only L1 ClusterShuffle (baseVer=4) pins min_inflight_version = 4; routine L2 Mix must not drag it down to 3.
	require.EqualValues(t, 4, mt.PullClusterScopeInflight(scope, 10).MinInflightVersion)
	routineDone := proto.Clone(routineL2MixPlan).(*datapb.CompactionTask)
	routineDone.State = datapb.CompactionTaskState_completed
	taskMeta.SaveCompactionTaskMemory(routineDone)
	require.EqualValues(t, 4, mt.PullClusterScopeInflight(scope, 10).MinInflightVersion)
	shuffleDone := proto.Clone(shufflePlan).(*datapb.CompactionTask)
	shuffleDone.State = datapb.CompactionTaskState_completed
	taskMeta.SaveCompactionTaskMemory(shuffleDone)
	require.EqualValues(t, 10, mt.PullClusterScopeInflight(scope, 10).MinInflightVersion)
}

func TestLoadMetaRetiresLegacyClusteringCompactionTaskSafely(t *testing.T) {
	ctx := context.Background()
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	mt.DataViewManager = dataview.NewManager(mt.Catalog, nil)
	mt.AddCollection(&meta.CollectionInfo{
		ID:            10,
		Partitions:    []int64{20},
		VChannelNames: []string{"ch-1"},
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true},
			},
		},
	})
	_, err = mt.DataViewManager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{
		CollectionID: 10,
		VChannels:    []string{"ch-1"},
	})
	require.NoError(t, err)

	inputSeg := meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 701, CollectionID: 10, PartitionID: 20, InsertChannel: "ch-1",
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, IsSorted: true, NumOfRows: 100,
		Binlogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 1, EntriesNum: 100}}}},
	})
	tmpSeg := meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 702, CollectionID: 10, PartitionID: 20, InsertChannel: "ch-1",
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L2, IsInvisible: true, NumOfRows: 100,
	})
	require.NoError(t, mt.AddSegment(ctx, inputSeg))
	require.NoError(t, mt.AddSegment(ctx, tmpSeg))
	mt.SetSegmentsCompacting(ctx, []int64{701}, true)

	taskMeta, err := ctask.NewCompactionTaskMeta(ctx, mt.Catalog)
	require.NoError(t, err)
	legacyTask := &datapb.CompactionTask{
		PlanID:         9901,
		TriggerID:      8801,
		Type:           datapb.CompactionType_ClusteringCompaction,
		State:          datapb.CompactionTaskState_executing,
		CollectionID:   10,
		PartitionID:    20,
		Channel:        "ch-1",
		InputSegments:  []int64{701},
		ResultSegments: []int64{702},
	}
	require.NoError(t, taskMeta.SaveCompactionTask(ctx, legacyTask))

	inspector := &Inspector{
		meta:               mt,
		compactionTaskMeta: taskMeta,
		executingTasks:     make(map[int64]ctask.CompactionTask),
		cleaningTasks:      make(map[int64]ctask.CompactionTask),
		queueTasks:         NewCompactionQueue(8, DefaultPrioritizer),
		stopCh:             make(chan struct{}),
	}
	defer inspector.Stop()

	require.NoError(t, inspector.LoadMeta())
	require.Empty(t, inspector.executingTasks)
	require.Zero(t, inspector.queueTasks.Len())
	require.False(t, mt.GetSegment(ctx, 701).IsCompacting, "rolling-upgrade recovery must release IsCompacting on legacy input segments")
	require.Equal(t, commonpb.SegmentState_Dropped, mt.GetSegment(ctx, 702).GetState(), "uncommitted legacy output segments must be dropped")
	saved := taskMeta.GetCompactionTasksByTriggerID(8801)
	require.Len(t, saved, 1)
	require.Equal(t, datapb.CompactionTaskState_cleaned, saved[0].GetState())
	require.Equal(t, datapb.CompactionTaskState_failed, saved[0].GetTerminalState())
}

func TestRetireLegacyClusteringCompactionPreservesPublishedOrOrphanedOutputs(t *testing.T) {
	ctx := context.Background()

	t.Run("parent_already_dropped_preserves_result_segments", func(t *testing.T) {
		mt, err := meta.NewMemoryMeta(t)
		require.NoError(t, err)
		mt.DataViewManager = dataview.NewManager(mt.Catalog, nil)
		mt.AddCollection(&meta.CollectionInfo{
			ID:            100,
			Partitions:    []int64{200},
			VChannelNames: []string{"ch-1"},
			Schema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
					{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true},
				},
			},
		})
		_, err = mt.DataViewManager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{
			CollectionID: 100,
			VChannels:    []string{"ch-1"},
		})
		require.NoError(t, err)

		require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:            801,
			CollectionID:  100,
			PartitionID:   200,
			InsertChannel: "ch-1",
			Level:         datapb.SegmentLevel_L1,
			State:         commonpb.SegmentState_Dropped,
			NumOfRows:     100,
		})))
		require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:            802,
			CollectionID:  100,
			PartitionID:   200,
			InsertChannel: "ch-1",
			Level:         datapb.SegmentLevel_L2,
			State:         commonpb.SegmentState_Flushed,
			IsInvisible:   true,
			NumOfRows:     100,
		})))
		taskMeta, err := ctask.NewCompactionTaskMeta(ctx, mt.Catalog)
		require.NoError(t, err)
		require.NoError(t, taskMeta.SaveCompactionTask(ctx, &datapb.CompactionTask{
			PlanID:         9901,
			TriggerID:      8901,
			CollectionID:   100,
			PartitionID:    200,
			Channel:        "ch-1",
			Type:           datapb.CompactionType_ClusteringCompaction,
			State:          datapb.CompactionTaskState_indexing,
			InputSegments:  []int64{801},
			ResultSegments: []int64{802},
		}))

		inspector := &Inspector{
			queueTasks:         NewCompactionQueue(10, DefaultPrioritizer),
			executingTasks:     make(map[int64]ctask.CompactionTask),
			cleaningTasks:      make(map[int64]ctask.CompactionTask),
			meta:               mt,
			compactionTaskMeta: taskMeta,
			stopCh:             make(chan struct{}),
		}
		defer inspector.Stop()

		require.NoError(t, inspector.LoadMeta())
		resSeg := mt.GetSegment(ctx, 802)
		require.NotNil(t, resSeg)
		require.Equal(t, commonpb.SegmentState_Flushed, resSeg.GetState(), "sole surviving ResultSegment must NOT be dropped when parent is already Dropped")
		require.False(t, resSeg.GetIsInvisible())
		saved := taskMeta.GetCompactionTasksByTriggerID(8901)
		require.Len(t, saved, 1)
		require.Equal(t, datapb.CompactionTaskState_completed, saved[0].GetTerminalState())
	})

	t.Run("legacy_published_partition_stats_with_healthy_parents_preserves_results", func(t *testing.T) {
		mt, err := meta.NewMemoryMeta(t)
		require.NoError(t, err)
		mt.DataViewManager = dataview.NewManager(mt.Catalog, nil)
		mt.AddCollection(&meta.CollectionInfo{
			ID:            101,
			Partitions:    []int64{201},
			VChannelNames: []string{"ch-1"},
			Schema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
					{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true},
				},
			},
		})
		_, err = mt.DataViewManager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{
			CollectionID: 101,
			VChannels:    []string{"ch-1"},
		})
		require.NoError(t, err)

		// Crash right after legacy completeTask() persisted CurrentPartitionStatsVersion = planID (9905)
		// BEFORE dropping parent segment 811 (so anyParentDropped == false!).
		require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:            811,
			CollectionID:  101,
			PartitionID:   201,
			InsertChannel: "ch-1",
			Level:         datapb.SegmentLevel_L1,
			State:         commonpb.SegmentState_Flushed,
			NumOfRows:     100,
		})))
		require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:            812,
			CollectionID:  101,
			PartitionID:   201,
			InsertChannel: "ch-1",
			Level:         datapb.SegmentLevel_L2,
			State:         commonpb.SegmentState_Flushed,
			IsInvisible:   false,
			NumOfRows:     100,
		})))
		psMeta, err := partitionstats.NewPartitionStatsMeta(ctx, mt.Catalog)
		require.NoError(t, err)
		require.NoError(t, psMeta.SavePartitionStatsAndVersion(&datapb.PartitionStatsInfo{
			CollectionID: 101,
			PartitionID:  201,
			VChannel:     "ch-1",
			Version:      9905,
			SegmentIDs:   []int64{812},
		}, 9905))

		taskMeta, err := ctask.NewCompactionTaskMeta(ctx, mt.Catalog)
		require.NoError(t, err)
		require.NoError(t, taskMeta.SaveCompactionTask(ctx, &datapb.CompactionTask{
			PlanID:         9905,
			TriggerID:      8905,
			CollectionID:   101,
			PartitionID:    201,
			Channel:        "ch-1",
			Type:           datapb.CompactionType_ClusteringCompaction,
			State:          datapb.CompactionTaskState_statistic,
			InputSegments:  []int64{811},
			ResultSegments: []int64{812},
		}))

		inspector := &Inspector{
			queueTasks:         NewCompactionQueue(10, DefaultPrioritizer),
			executingTasks:     make(map[int64]ctask.CompactionTask),
			cleaningTasks:      make(map[int64]ctask.CompactionTask),
			meta:               mt,
			compactionTaskMeta: taskMeta,
			partitionStatsMeta: psMeta,
			stopCh:             make(chan struct{}),
		}
		defer inspector.Stop()

		require.NoError(t, inspector.LoadMeta())
		require.Equal(t, commonpb.SegmentState_Flushed, mt.GetSegment(ctx, 812).GetState(),
			"legacyPublished must preserve visible ResultSegment even when parent 811 was not yet Dropped")
		require.Equal(t, commonpb.SegmentState_Dropped, mt.GetSegment(ctx, 811).GetState(),
			"legacyPublished recovery must finish retiring parent segment 811")
		saved := taskMeta.GetCompactionTasksByTriggerID(8905)
		require.Len(t, saved, 1)
		require.Equal(t, datapb.CompactionTaskState_completed, saved[0].GetTerminalState())
	})

	t.Run("abort_uncommitted_legacy_cleans_tmp_prealloc_partitionstats_and_analyze", func(t *testing.T) {
		mt, err := meta.NewMemoryMeta(t)
		require.NoError(t, err)
		mt.DataViewManager = dataview.NewManager(mt.Catalog, nil)
		mt.AddCollection(&meta.CollectionInfo{
			ID:            102,
			Partitions:    []int64{202},
			VChannelNames: []string{"ch-1"},
			Schema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
					{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true},
				},
			},
		})
		_, err = mt.DataViewManager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{
			CollectionID: 102,
			VChannels:    []string{"ch-1"},
		})
		require.NoError(t, err)

		for _, seg := range []*meta.SegmentInfo{
			meta.NewSegmentInfo(&datapb.SegmentInfo{
				ID: 821, CollectionID: 102, PartitionID: 202, InsertChannel: "ch-1",
				Level: datapb.SegmentLevel_L1, State: commonpb.SegmentState_Flushed, NumOfRows: 100,
			}),
			meta.NewSegmentInfo(&datapb.SegmentInfo{
				ID: 822, CollectionID: 102, PartitionID: 202, InsertChannel: "ch-1",
				Level: datapb.SegmentLevel_L2, State: commonpb.SegmentState_Flushed, IsInvisible: true, NumOfRows: 50,
			}),
			meta.NewSegmentInfo(&datapb.SegmentInfo{
				ID: 823, CollectionID: 102, PartitionID: 202, InsertChannel: "ch-1",
				Level: datapb.SegmentLevel_L2, State: commonpb.SegmentState_Flushed, IsInvisible: true, NumOfRows: 50,
				CompactionFrom: []int64{822},
			}),
			meta.NewSegmentInfo(&datapb.SegmentInfo{
				ID: 830, CollectionID: 102, PartitionID: 202, InsertChannel: "ch-1",
				Level: datapb.SegmentLevel_L2, State: commonpb.SegmentState_Flushed, IsInvisible: true, NumOfRows: 50,
				CompactionFrom: []int64{821},
			}),
		} {
			require.NoError(t, mt.AddSegment(ctx, seg))
		}
		mt.SetSegmentsCompacting(ctx, []int64{821}, true)

		am, err := analyze.NewAnalyzeMeta(ctx, mt.Catalog)
		require.NoError(t, err)
		require.NoError(t, am.AddAnalyzeTask(&indexpb.AnalyzeTask{
			TaskID:       7701,
			CollectionID: 102,
			PartitionID:  202,
			FieldID:      101,
			State:        indexpb.JobState_JobStateInProgress,
		}))
		cleaner := &recordingPartitionStatsCleaner{}

		taskMeta, err := ctask.NewCompactionTaskMeta(ctx, mt.Catalog)
		require.NoError(t, err)
		require.NoError(t, taskMeta.SaveCompactionTask(ctx, &datapb.CompactionTask{
			PlanID:                 9909,
			TriggerID:              8909,
			AnalyzeTaskID:          7701,
			CollectionID:           102,
			PartitionID:            202,
			Channel:                "ch-1",
			Type:                   datapb.CompactionType_ClusteringCompaction,
			State:                  datapb.CompactionTaskState_executing,
			InputSegments:          []int64{821},
			TmpSegments:            []int64{822},
			PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 829, End: 835},
		}))

		inspector := &Inspector{
			queueTasks:            NewCompactionQueue(10, DefaultPrioritizer),
			executingTasks:        make(map[int64]ctask.CompactionTask),
			cleaningTasks:         make(map[int64]ctask.CompactionTask),
			meta:                  mt,
			compactionTaskMeta:    taskMeta,
			analyzeMeta:           am,
			partitionStatsCleaner: cleaner,
			stopCh:                make(chan struct{}),
		}
		defer inspector.Stop()

		require.NoError(t, inspector.LoadMeta())
		require.False(t, mt.GetSegment(ctx, 821).IsCompacting)
		require.Equal(t, commonpb.SegmentState_Flushed, mt.GetSegment(ctx, 821).GetState())
		require.Equal(t, commonpb.SegmentState_Dropped, mt.GetSegment(ctx, 822).GetState(), "TmpSegment must be dropped")
		require.Equal(t, commonpb.SegmentState_Dropped, mt.GetSegment(ctx, 823).GetState(), "CompactionTo(TmpSegment) must be dropped")
		require.Equal(t, commonpb.SegmentState_Dropped, mt.GetSegment(ctx, 830).GetState(), "PreAllocated CompactionTo(InputSegment) must be dropped")
		require.Len(t, cleaner.cleaned, 1)
		require.EqualValues(t, 9909, cleaner.cleaned[0].GetVersion())
		require.EqualValues(t, 7701, cleaner.cleaned[0].GetAnalyzeTaskID())
		require.Equal(t, indexpb.JobState_JobStateFailed, am.GetTask(7701).GetState())
		saved := taskMeta.GetCompactionTasksByTriggerID(8909)
		require.Len(t, saved, 1)
		require.Equal(t, datapb.CompactionTaskState_failed, saved[0].GetTerminalState())
	})
}

func TestInspectorLoadMetaSeedsPreStageL2ClusterShuffleIntoDeltaLedger(t *testing.T) {
	ctx := context.Background()
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true},
		},
	}
	mt.AddCollection(&meta.CollectionInfo{
		ID:            110,
		Partitions:    []int64{210},
		VChannelNames: []string{"ch-1"},
		Schema:        schema,
	})
	require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 9101, CollectionID: 110, PartitionID: 210, InsertChannel: "ch-1",
		Level: datapb.SegmentLevel_L2, State: commonpb.SegmentState_Flushed, IsSorted: true,
		NumOfRows: 1000, ClusterGroupId: 701, ClusterSnapshotVersion: 2,
	})))

	scope := &clusteringpb.ClusterScope{CollectionId: 110, PartitionId: 210, Channel: "ch-1", FieldId: 101}
	v2Ref := &clusteringpb.ClusterSnapshotRef{
		Scope:   scope,
		Version: 2,
		Path:    "files/cluster_snapshot/110/210/ch-1/101/500/2-att2/snapshot",
	}
	taskMeta, err := ctask.NewCompactionTaskMeta(ctx, mt.Catalog)
	require.NoError(t, err)
	require.NoError(t, taskMeta.SaveCompactionTask(ctx, &datapb.CompactionTask{
		PlanID:                9951,
		TriggerID:             8951,
		CollectionID:          110,
		PartitionID:           210,
		Channel:               "ch-1",
		Type:                  datapb.CompactionType_ClusterShuffleCompaction,
		State:                 datapb.CompactionTaskState_executing,
		NodeID:                77,
		Schema:                schema,
		ClusteringKeyField:    schema.Fields[1],
		InputSegments:         []int64{9101},
		TargetClusterGroupIds: []int64{701},
		RouteSnapshot:         v2Ref,
	}))

	sched := globaltask.NewMockGlobalScheduler(t)
	sched.EXPECT().Enqueue(mock.Anything).Return().Maybe()
	inspector := &Inspector{
		queueTasks:         NewCompactionQueue(10, DefaultPrioritizer),
		executingTasks:     make(map[int64]ctask.CompactionTask),
		cleaningTasks:      make(map[int64]ctask.CompactionTask),
		meta:               mt,
		compactionTaskMeta: taskMeta,
		scheduler:          sched,
		stopCh:             make(chan struct{}),
	}
	defer inspector.Stop()

	require.NoError(t, inspector.LoadMeta())

	// 1. Pre-stage (executing, group == nil) L2 shuffle is observed by stateless Pull:
	//    - reports HasActiveL2Shuffle=true
	//    - exposes input 9101 in ActiveL2InputSegments
	//    - pins MinInflightVersion at V=2
	pulledPre := mt.PullClusterScopeInflight(scope, 4)
	require.True(t, pulledPre.HasActiveL2Shuffle)
	require.Equal(t, map[int64]struct{}{9101: {}}, pulledPre.ActiveL2InputSegments)
	require.EqualValues(t, 2, pulledPre.MinInflightVersion)

	// 2. Cleaning the recovered pre-stage task clears pulled L2 inflight state immediately.
	loaded := inspector.executingTasks[9951]
	require.NotNil(t, loaded)
	require.True(t, loaded.Clean())
	pulledPost := mt.PullClusterScopeInflight(scope, 4)
	require.False(t, pulledPost.HasActiveL2Shuffle)
	require.Empty(t, pulledPost.ActiveL2InputSegments)
	require.EqualValues(t, 4, pulledPost.MinInflightVersion)
}
