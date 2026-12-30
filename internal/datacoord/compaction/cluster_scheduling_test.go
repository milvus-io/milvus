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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/policy"
	ctask "github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	globaltask "github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func writeSchedulingVectorSnapshot(
	t *testing.T,
	cm storage.ChunkManager,
	scope *clusteringpb.ClusterScope,
	path string,
	analyzeVer, snapVer int64,
	analyzeTime uint64,
	groups []*clusteringpb.GroupState,
) *clusteringpb.ClusterSnapshotRef {
	t.Helper()
	var totalCentroids int32
	for _, g := range groups {
		if !g.GetIsNullGroup() {
			if g.GetTotalCentroids() == 0 {
				g.TotalCentroids = 1
			}
			totalCentroids += g.GetTotalCentroids()
		}
	}
	if totalCentroids == 0 {
		totalCentroids = 1
	}
	dir, _ := metautil.ClusterSnapshotDirFromPath(path)
	snap, err := clusterutil.NewSnapshot(&clusteringpb.ClusterStatsSnapshot{
		FormatVersion:  clusterutil.SnapshotFormatVersion,
		Scope:          scope,
		Version:        snapVer,
		AnalyzeVersion: analyzeVer,
		AnalyzeTime:    analyzeTime,
		DataType:       schemapb.DataType_FloatVector,
		Groups:         groups,
		Spec: &clusteringpb.ClusterStatsSnapshot_Vector{
			Vector: &clusteringpb.VectorClusterSpec{
				MetricType:        "L2",
				Dim:               4,
				NumCentroids:      totalCentroids,
				CentroidsFile:     dir + metautil.ClusterCentroidsFile,
				CentroidsFileSize: 128,
				HeadIndexFiles:    []string{dir + "head/data"},
				HeadIndexVersion:  1,
				HeadIndexParams:   map[string]string{"index_type": "HNSW"},
			},
		},
	})
	require.NoError(t, err)
	raw, err := snap.MarshalBinary()
	require.NoError(t, err)
	require.NoError(t, cm.Write(context.Background(), path, raw))
	return &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: snapVer, Path: path}
}

func bindTestShuffleTaskSource(mt *meta.Meta, taskMeta *ctask.CompactionTaskMeta) {
	mt.SetClusterShuffleTaskSource(func(collectionID int64, visit func(planID int64, scope *clusteringpb.ClusterScope, routeRef *clusteringpb.ClusterSnapshotRef, targetGroupIDs, inputSegIDs []int64)) {
		taskMeta.RLock()
		defer taskMeta.RUnlock()
		for _, tasks := range taskMeta.CompactionTasks {
			for _, task := range tasks {
				if task == nil || task.GetType() != datapb.CompactionType_ClusterShuffleCompaction {
					continue
				}
				if collectionID > 0 && task.GetCollectionID() != collectionID {
					continue
				}
				switch task.GetState() {
				case datapb.CompactionTaskState_completed,
					datapb.CompactionTaskState_failed,
					datapb.CompactionTaskState_timeout,
					datapb.CompactionTaskState_cleaned:
					continue
				}
				visit(task.GetPlanID(), resolveShuffleTaskScope(task), task.GetRouteSnapshot(), task.GetTargetClusterGroupIds(), task.GetInputSegments())
			}
		}
	})
}

func TestCompactionQueueClusterShuffleL1AheadOfL2AndPlanIDAscTieBreak(t *testing.T) {
	mkShuffle := func(planID, targetGID int64) ctask.CompactionTask {
		var targets []int64
		if targetGID > 0 {
			targets = []int64{targetGID}
		}
		return ctask.NewClusterShuffleTask(&datapb.CompactionTask{
			PlanID:                planID,
			Type:                  datapb.CompactionType_ClusterShuffleCompaction,
			State:                 datapb.CompactionTaskState_pipelining,
			TargetClusterGroupIds: targets,
		}, nil, nil, nil, nil, nil)
	}

	for _, p := range []struct {
		name string
		fn   Prioritizer
	}{
		{name: "LevelPrioritizer", fn: LevelPrioritizer},
		{name: "MixFirstPrioritizer", fn: MixFirstPrioritizer},
	} {
		t.Run(p.name, func(t *testing.T) {
			q := NewCompactionQueue(16, p.fn)

			// Enqueue L2 Shuffle tasks out of PlanID order (PlanID 103, 101, 102)
			// plus L1 Shuffle tasks (PlanID 202, 201).
			// Expected dequeue order for tiered prioritizers:
			// 1. All L1 Shuffle tasks (TargetClusterGroupId == 0) ordered by PlanID ASC: 201, 202
			// 2. All L2 Shuffle tasks (TargetClusterGroupId > 0) ordered by PlanID ASC: 101, 102, 103
			for _, task := range []ctask.CompactionTask{
				mkShuffle(103, 503),
				mkShuffle(202, 0),
				mkShuffle(101, 501),
				mkShuffle(201, 0),
				mkShuffle(102, 502),
			} {
				require.NoError(t, q.Enqueue(task))
			}

			var gotPlanIDs []int64
			for q.Len() > 0 {
				next, err := q.Dequeue()
				require.NoError(t, err)
				gotPlanIDs = append(gotPlanIDs, next.GetTaskProto().GetPlanID())
			}
			require.Equal(t, []int64{201, 202, 101, 102, 103}, gotPlanIDs)
		})
	}

	t.Run("DefaultPrioritizerPurePlanIDNoInversion", func(t *testing.T) {
		q := NewCompactionQueue(16, DefaultPrioritizer)
		l0Task := ctask.NewL0CompactionTask(&datapb.CompactionTask{
			PlanID: 90,
			Type:   datapb.CompactionType_Level0DeleteCompaction,
		}, nil, nil, nil)
		mixTask := ctask.NewMixCompactionTask(&datapb.CompactionTask{
			PlanID: 150,
			Type:   datapb.CompactionType_MixCompaction,
		}, nil, nil, nil, nil)

		for _, task := range []ctask.CompactionTask{
			mkShuffle(202, 0),
			mixTask,
			mkShuffle(103, 503),
			l0Task,
			mkShuffle(101, 501),
		} {
			require.NoError(t, q.Enqueue(task))
		}

		var gotPlanIDs []int64
		for q.Len() > 0 {
			next, err := q.Dequeue()
			require.NoError(t, err)
			gotPlanIDs = append(gotPlanIDs, next.GetTaskProto().GetPlanID())
		}
		// DefaultPrioritizer uses PlanID uniformly so ClusterShuffleCompaction (PlanID 101, 103, 202)
		// never jumps ahead of earlier L0 (PlanID 90) or Mix (PlanID 150) tasks via fixed 50/51 constants.
		require.Equal(t, []int64{90, 101, 103, 150, 202}, gotPlanIDs)
	})
}

func TestEnqueueRequiredBypassesSoftCapacity(t *testing.T) {
	q := NewCompactionQueue(1, DefaultPrioritizer)
	t1 := ctask.NewMixCompactionTask(&datapb.CompactionTask{
		PlanID: 1,
		Type:   datapb.CompactionType_MixCompaction,
	}, nil, nil, nil, nil)
	t2 := ctask.NewMixCompactionTask(&datapb.CompactionTask{
		PlanID: 2,
		Type:   datapb.CompactionType_SortCompaction,
	}, nil, nil, nil, nil)

	require.NoError(t, q.Enqueue(t1))
	require.Error(t, q.Enqueue(t2))
	q.EnqueueRequired(t2)
	require.Equal(t, 2, q.Len())
}

func TestInspectorEnqueueRegistersInflightAndAllowsUnboundedScopeConcurrency(t *testing.T) {
	ctx := context.Background()
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)

	ckField := &schemapb.FieldSchema{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true}
	schema := &schemapb.CollectionSchema{
		Name: "sched_cluster_coll",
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

	// Add 6 sorted L1 segments (to verify >4 concurrent L1 Shuffles on one scope without any per-scope cap!)
	// plus 2 L2 segments in group 801 (versions 2 and 4) for routine L2 MixCompaction.
	for i := int64(1); i <= 6; i++ {
		require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 1000 + i, CollectionID: 10, PartitionID: 20, InsertChannel: "ch-1",
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, IsSorted: true, NumOfRows: 100,
			Binlogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: i, EntriesNum: 100}}}},
		})))
	}
	for idx, ver := range []int64{2, 4} {
		segID := int64(2001 + idx)
		require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: segID, CollectionID: 10, PartitionID: 20, InsertChannel: "ch-1",
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L2, IsSorted: true, NumOfRows: 100,
			ClusterGroupId: 801, ClusterSnapshotVersion: ver,
			Binlogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 100 + segID, EntriesNum: 100}}}},
		})))
	}

	taskMeta, err := ctask.NewCompactionTaskMeta(ctx, mt.Catalog)
	require.NoError(t, err)
	bindTestShuffleTaskSource(mt, taskMeta)
	var nextID atomic.Int64
	nextID.Store(5000)
	alloc := allocator.NewMockAllocator(t)
	alloc.EXPECT().AllocID(mock.Anything).RunAndReturn(func(context.Context) (int64, error) {
		return nextID.Add(1), nil
	}).Maybe()
	alloc.EXPECT().AllocN(mock.Anything).RunAndReturn(func(n int64) (int64, int64, error) {
		begin := nextID.Add(max(int64(1), n)) - max(int64(1), n) + 1
		return begin, begin + max(int64(1), n), nil
	}).Maybe()
	alloc.EXPECT().AllocTimestamp(mock.Anything).Return(uint64(1000), nil).Maybe()
	scheduler := globaltask.NewMockGlobalScheduler(t)

	inspector := &Inspector{
		meta:               mt,
		allocator:          alloc,
		compactionTaskMeta: taskMeta,
		scheduler:          scheduler,
		executingTasks:     make(map[int64]ctask.CompactionTask),
		cleaningTasks:      make(map[int64]ctask.CompactionTask),
		queueTasks:         NewCompactionQueue(32, DefaultPrioritizer),
		stopCh:             make(chan struct{}),
	}
	defer inspector.Stop()

	// Enqueue 6 concurrent L1 Shuffles on the exact same scope (no per-scope concurrency cap!).
	for i := int64(1); i <= 6; i++ {
		require.NoError(t, inspector.EnqueueCompaction(&datapb.CompactionTask{
			PlanID:             500 + i,
			TriggerID:          1,
			Type:               datapb.CompactionType_ClusterShuffleCompaction,
			CollectionID:       10,
			PartitionID:        20,
			Channel:            "ch-1",
			InputSegments:      []int64{1000 + i},
			Schema:             schema,
			ClusteringKeyField: ckField,
			RouteSnapshot: &clusteringpb.ClusterSnapshotRef{
				Scope:   scope,
				Version: 5,
				Path:    "files/cluster_snapshot/10/20/ch-1/101/1/5-att5/snapshot",
			},
		}))
	}
	pulled := mt.PullClusterScopeInflight(scope, 10)
	require.Len(t, pulled.ActiveL1PlanIDs, 6)
	require.EqualValues(t, 5, pulled.MinInflightVersion)

	// Enqueue a routine L2 MixCompaction on group 801 (versions 2 and 4): must NOT drag MinInflightVersion below 5!
	require.NoError(t, inspector.EnqueueCompaction(&datapb.CompactionTask{
		PlanID:        601,
		TriggerID:     2,
		Type:          datapb.CompactionType_MixCompaction,
		CollectionID:  10,
		PartitionID:   20,
		Channel:       "ch-1",
		InputSegments: []int64{2001, 2002},
		Schema:        schema,
	}))
	require.EqualValues(t, 5, mt.PullClusterScopeInflight(scope, 10).MinInflightVersion,
		"routine L2 MixCompaction must not drag MinInflightVersion down to cold segment versions")

	// Dequeue all 7 tasks and invoke Clean() -> stateless Pull immediately reflects task completion.
	require.Equal(t, 7, inspector.queueTasks.Len())
	for inspector.queueTasks.Len() > 0 {
		next, dErr := inspector.queueTasks.Dequeue()
		require.NoError(t, dErr)
		require.True(t, next.Clean())
	}
	pulledAfter := mt.PullClusterScopeInflight(scope, 10)
	require.Empty(t, pulledAfter.ActiveL1PlanIDs)
	require.EqualValues(t, 10, pulledAfter.MinInflightVersion)
}

func TestInspectorSchedulePreservesDeferredEnqueueRequiredTasksAboveCapacity(t *testing.T) {
	ctx := context.Background()
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	taskMeta, err := ctask.NewCompactionTaskMeta(ctx, mt.Catalog)
	require.NoError(t, err)

	var dispatched []int64
	scheduler := globaltask.NewMockGlobalScheduler(t)
	scheduler.EXPECT().Enqueue(mock.Anything).Run(func(tk globaltask.Task) {
		dispatched = append(dispatched, tk.GetTaskID())
	}).Maybe()

	inspector := &Inspector{
		meta:               mt,
		compactionTaskMeta: taskMeta,
		scheduler:          scheduler,
		executingTasks:     make(map[int64]ctask.CompactionTask),
		cleaningTasks:      make(map[int64]ctask.CompactionTask),
		queueTasks:         NewCompactionQueue(1, DefaultPrioritizer), // soft capacity = 1
		stopCh:             make(chan struct{}),
	}
	defer inspector.Stop()

	// An L0 delete compaction is currently executing on ch-1, deferring any SortCompaction on ch-1.
	inspector.executingTasks[700] = ctask.NewL0CompactionTask(&datapb.CompactionTask{
		PlanID:  700,
		Type:    datapb.CompactionType_Level0DeleteCompaction,
		Channel: "ch-1",
		State:   datapb.CompactionTaskState_executing,
	}, nil, mt, taskMeta)

	// Admit TWO required Private Sort / recovered tasks via submitTaskWithCap(..., true), exceeding capacity=1.
	s1 := ctask.NewMixCompactionTask(&datapb.CompactionTask{
		PlanID:  701,
		Type:    datapb.CompactionType_SortCompaction,
		Channel: "ch-1",
		State:   datapb.CompactionTaskState_pipelining,
	}, nil, mt, taskMeta, nil)
	s2 := ctask.NewMixCompactionTask(&datapb.CompactionTask{
		PlanID:  702,
		Type:    datapb.CompactionType_SortCompaction,
		Channel: "ch-1",
		State:   datapb.CompactionTaskState_pipelining,
	}, nil, mt, taskMeta, nil)
	require.NoError(t, inspector.submitTaskWithCap(s1, true))
	require.NoError(t, inspector.submitTaskWithCap(s2, true))
	require.Equal(t, 2, inspector.queueTasks.Len())

	// First schedule pass: both tasks are deferred by executing L0 on ch-1; NEITHER may be dropped!
	selected := inspector.schedule()
	require.Empty(t, selected)
	require.Equal(t, 2, inspector.queueTasks.Len(), "deferred EnqueueRequired tasks must not be dropped past soft capacity")

	// Clear L0 exclusion and run second schedule pass: BOTH PlanIDs 701 and 702 must dispatch!
	delete(inspector.executingTasks, 700)
	selected = inspector.schedule()
	require.Len(t, selected, 2)
	require.Equal(t, []int64{701, 702}, dispatched)
}

func TestRemoveTasksByChannelReleasesClusterShuffleAndDeltaLedgerInflight(t *testing.T) {
	ctx := context.Background()
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	taskMeta, err := ctask.NewCompactionTaskMeta(ctx, mt.Catalog)
	require.NoError(t, err)
	bindTestShuffleTaskSource(mt, taskMeta)

	ckField := &schemapb.FieldSchema{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true}
	schema := &schemapb.CollectionSchema{
		Name: "rm_chan_coll",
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
	for idx, gid := range []int64{501, 502, 501, 502, 503} {
		segID := int64(3001 + idx)
		require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: segID, CollectionID: 10, PartitionID: 20, InsertChannel: "ch-1",
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L2, IsSorted: true, NumOfRows: 100,
			ClusterGroupId: gid, ClusterSnapshotVersion: int64((idx % 2) + 1),
			Binlogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: segID, EntriesNum: 100}}}},
		})))
	}

	var nextID atomic.Int64
	nextID.Store(8000)
	alloc := allocator.NewMockAllocator(t)
	alloc.EXPECT().AllocID(mock.Anything).RunAndReturn(func(context.Context) (int64, error) {
		return nextID.Add(1), nil
	}).Maybe()
	alloc.EXPECT().AllocN(mock.Anything).RunAndReturn(func(n int64) (int64, int64, error) {
		begin := nextID.Add(max(int64(1), n)) - max(int64(1), n) + 1
		return begin, begin + max(int64(1), n), nil
	}).Maybe()
	alloc.EXPECT().AllocTimestamp(mock.Anything).Return(uint64(1000), nil).Maybe()

	scheduler := globaltask.NewMockGlobalScheduler(t)
	scheduler.EXPECT().Enqueue(mock.Anything).Return().Once()
	scheduler.EXPECT().AbortAndRemoveTask(int64(801)).Return().Once()

	inspector := &Inspector{
		meta:               mt,
		allocator:          alloc,
		compactionTaskMeta: taskMeta,
		scheduler:          scheduler,
		executingTasks:     make(map[int64]ctask.CompactionTask),
		cleaningTasks:      make(map[int64]ctask.CompactionTask),
		queueTasks:         NewCompactionQueue(16, DefaultPrioritizer),
		stopCh:             make(chan struct{}),
	}
	defer inspector.Stop()

	// Task 801: L2 Shuffle on group 501 (baseVer=1), scheduled into executingTasks.
	require.NoError(t, inspector.EnqueueCompaction(&datapb.CompactionTask{
		PlanID:                801,
		TriggerID:             1,
		Type:                  datapb.CompactionType_ClusterShuffleCompaction,
		CollectionID:          10,
		PartitionID:           20,
		Channel:               "ch-1",
		InputSegments:         []int64{3001},
		Schema:                schema,
		ClusteringKeyField:    ckField,
		TargetClusterGroupIds: []int64{501},
		RouteSnapshot:         &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 1, Path: "files/cluster_snapshot/10/20/ch-1/101/1/1-a/snapshot"},
	}))
	require.Len(t, inspector.schedule(), 1)

	// Task 802: L2 Shuffle on groups [502, 503] (baseVer=2), remaining in queueTasks.
	require.NoError(t, inspector.EnqueueCompaction(&datapb.CompactionTask{
		PlanID:                802,
		TriggerID:             1,
		Type:                  datapb.CompactionType_ClusterShuffleCompaction,
		CollectionID:          10,
		PartitionID:           20,
		Channel:               "ch-1",
		InputSegments:         []int64{3002},
		Schema:                schema,
		ClusteringKeyField:    ckField,
		TargetClusterGroupIds: []int64{502, 503},
		RouteSnapshot:         &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 2, Path: "files/cluster_snapshot/10/20/ch-1/101/1/2-a/snapshot"},
	}))

	pulledActive := mt.PullClusterScopeInflight(scope, 5)
	require.EqualValues(t, 1, pulledActive.MinInflightVersion)
	require.True(t, pulledActive.HasActiveL2Shuffle)
	require.Contains(t, pulledActive.ActiveL2InputSegments, int64(3001))
	require.Contains(t, pulledActive.ActiveL2InputSegments, int64(3002))

	// Overlapping input segment 3001 is rejected by segment-level isCompacting lock,
	// whereas a disjoint segment 3003 in the same group 501 is allowed (Handoff budget governs concurrency).
	require.ErrorIs(t, inspector.EnqueueCompaction(&datapb.CompactionTask{
		PlanID: 9991, TriggerID: 2, Type: datapb.CompactionType_ClusterShuffleCompaction,
		CollectionID: 10, PartitionID: 20, Channel: "ch-1", InputSegments: []int64{3001},
		Schema: schema, ClusteringKeyField: ckField, TargetClusterGroupIds: []int64{501},
		RouteSnapshot: &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 1, Path: "files/cluster_snapshot/10/20/ch-1/101/1/1-a/snapshot"},
	}), merr.ErrCompactionPlanConflict)

	inspector.RemoveTasksByChannel("ch-1")

	pulledAfter := mt.PullClusterScopeInflight(scope, 5)
	require.EqualValues(t, 5, pulledAfter.MinInflightVersion,
		"RemoveTasksByChannel must clear pulled inflight watermarks for both queued and executing tasks")
	require.False(t, pulledAfter.HasActiveL2Shuffle)
	require.Empty(t, pulledAfter.ActiveL2InputSegments)
	require.NoError(t, inspector.EnqueueCompaction(&datapb.CompactionTask{
		PlanID: 9991, TriggerID: 3, Type: datapb.CompactionType_ClusterShuffleCompaction,
		CollectionID: 10, PartitionID: 20, Channel: "ch-1", InputSegments: []int64{3001},
		Schema: schema, ClusteringKeyField: ckField, TargetClusterGroupIds: []int64{501},
		RouteSnapshot: &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 1, Path: "files/cluster_snapshot/10/20/ch-1/101/1/1-a/snapshot"},
	}))
	require.NoError(t, inspector.EnqueueCompaction(&datapb.CompactionTask{
		PlanID: 9992, TriggerID: 3, Type: datapb.CompactionType_ClusterShuffleCompaction,
		CollectionID: 10, PartitionID: 20, Channel: "ch-1", InputSegments: []int64{3002},
		Schema: schema, ClusteringKeyField: ckField, TargetClusterGroupIds: []int64{502},
		RouteSnapshot: &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 2, Path: "files/cluster_snapshot/10/20/ch-1/101/1/2-a/snapshot"},
	}))
}

func TestOrphanClusterShuffleChangeGroupRecoveryReleasesL2GroupAfterTerminalTransition(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)

	schema := &schemapb.CollectionSchema{
		Name: "f9_orphan_group_coll",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true},
		},
	}
	mt.AddCollection(&meta.CollectionInfo{ID: 10, Schema: schema, Partitions: []int64{20}, VChannelNames: []string{"ch-1"}})
	scope := &clusteringpb.ClusterScope{CollectionId: 10, PartitionId: 20, Channel: "ch-1", FieldId: 101}
	v1Ref := &clusteringpb.ClusterSnapshotRef{
		Scope:   scope,
		Version: 1,
		Path:    metautil.BuildClusterStatsSnapshotAttemptPath("files", 10, 20, "ch-1", 101, 1, 1, "att1"),
	}

	require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 4001, CollectionID: 10, PartitionID: 20, InsertChannel: "ch-1",
		NumOfRows: 100, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L2,
		IsSorted: true, ClusterGroupId: 501, ClusterSnapshotVersion: 1,
		Binlogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 40010, EntriesNum: 100}}}},
	})))
	require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 4002, CollectionID: 10, PartitionID: 20, InsertChannel: "ch-1",
		NumOfRows: 100, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L2,
		IsInvisible: true, IsSorted: true, ClusterGroupId: 501, ClusterSnapshotVersion: 1,
		Binlogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 40020, EntriesNum: 100}}}},
	})))
	require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 4003, CollectionID: 10, PartitionID: 20, InsertChannel: "ch-1",
		NumOfRows: 100, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L2,
		IsSorted: true, ClusterGroupId: 501, ClusterSnapshotVersion: 1,
		Binlogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 40030, EntriesNum: 100}}}},
	})))

	orphanGroup, ok, err := mt.StageAdmittedChange(ctx, &model.SegmentChangeGroup{
		GroupID:              8801,
		SourceJobID:          8801,
		Source:               model.SegmentChangeSourceClusterShuffle,
		CollectionID:         10,
		PartitionID:          20,
		VChannel:             "ch-1",
		NewSegmentIDs:        []int64{4002},
		SupersededSegmentIDs: []int64{4001},
		Cluster: &model.ClusterChangeState{
			ExpectedSnapshot:    v1Ref,
			BaseSnapshotVersion: 1,
			RepairGroupIDs:      []int64{501},
		},
	}, true)
	require.NoError(t, err)
	require.True(t, ok)

	taskMeta, err := ctask.NewCompactionTaskMeta(ctx, mt.Catalog)
	require.NoError(t, err)
	alloc := allocator.NewMockAllocator(t)
	alloc.EXPECT().AllocN(mock.Anything).Return(int64(9000), int64(9100), nil).Maybe()
	alloc.EXPECT().AllocTimestamp(mock.Anything).Return(uint64(1000), nil).Maybe()
	scheduler := globaltask.NewMockGlobalScheduler(t)
	inspector := &Inspector{
		meta:               mt,
		allocator:          alloc,
		compactionTaskMeta: taskMeta,
		scheduler:          scheduler,
		executingTasks:     make(map[int64]ctask.CompactionTask),
		cleaningTasks:      make(map[int64]ctask.CompactionTask),
		queueTasks:         NewCompactionQueue(16, DefaultPrioritizer),
		stopCh:             make(chan struct{}),
	}
	defer inspector.Stop()

	require.NoError(t, inspector.LoadMeta())
	// While orphan group 8801 is non-terminal, stateless Pull reports active L2 shuffle and superseded input 4001.
	pulledOrphan := mt.PullClusterScopeInflight(scope, 2)
	require.True(t, pulledOrphan.HasActiveL2Shuffle)
	require.Contains(t, pulledOrphan.ActiveL2InputSegments, int64(4001))
	require.EqualValues(t, 1, pulledOrphan.MinInflightVersion)

	// Once the orphan group reaches a terminal state, pulled L2 inflight state clears immediately.
	require.NoError(t, mt.AbortProducerChange(ctx, orphanGroup, "orphan recovery abort"))
	pulledCleared := mt.PullClusterScopeInflight(scope, 2)
	require.False(t, pulledCleared.HasActiveL2Shuffle)
	require.Empty(t, pulledCleared.ActiveL2InputSegments)
	require.EqualValues(t, 2, pulledCleared.MinInflightVersion)
	require.NoError(t, inspector.EnqueueCompaction(&datapb.CompactionTask{
		PlanID: 8802, TriggerID: 1, Type: datapb.CompactionType_ClusterShuffleCompaction,
		CollectionID: 10, PartitionID: 20, Channel: "ch-1", InputSegments: []int64{4001},
		Schema: schema, ClusteringKeyField: schema.Fields[1], TargetClusterGroupIds: []int64{501},
		RouteSnapshot: v1Ref,
	}))
}

func TestGlobalSchedulerPreservesL1AheadOfL2ClusterShuffleUnderSlotSaturation(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	prevPrio := pt.DataCoordCfg.CompactionTaskPrioritizer.SwapTempValue("level")
	prevInterval := pt.DataCoordCfg.TaskScheduleInterval.SwapTempValue("20")
	t.Cleanup(func() {
		pt.DataCoordCfg.CompactionTaskPrioritizer.SwapTempValue(prevPrio)
		pt.DataCoordCfg.TaskScheduleInterval.SwapTempValue(prevInterval)
	})

	ctx := context.Background()
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)

	ckField := &schemapb.FieldSchema{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true}
	schema := &schemapb.CollectionSchema{
		Name: "f13_scheduler_prio_coll",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			ckField,
		},
	}
	mt.AddCollection(&meta.CollectionInfo{ID: 10, Schema: schema, Partitions: []int64{20}, VChannelNames: []string{"ch-1"}})
	for _, segID := range []int64{5001, 5002} {
		lvl := datapb.SegmentLevel_L2
		gid := int64(701)
		if segID == 5002 {
			lvl = datapb.SegmentLevel_L1
			gid = 0
		}
		require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: segID, CollectionID: 10, PartitionID: 20, InsertChannel: "ch-1",
			NumOfRows: 100, State: commonpb.SegmentState_Flushed, Level: lvl, IsSorted: true,
			ClusterGroupId: gid, ClusterSnapshotVersion: 1,
			Binlogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: segID * 10, EntriesNum: 100, LogSize: 1024, MemorySize: 1024}}}},
		})))
	}

	taskMeta, err := ctask.NewCompactionTaskMeta(ctx, mt.Catalog)
	require.NoError(t, err)
	var nextID atomic.Int64
	nextID.Store(9000)
	alloc := allocator.NewMockAllocator(t)
	alloc.EXPECT().AllocN(mock.Anything).RunAndReturn(func(n int64) (int64, int64, error) {
		b := nextID.Add(n) - n + 1
		return b, b + n, nil
	}).Maybe()
	handler := meta.NewNMockHandler(t)
	vm := index.NewTestVersionManager()

	var slotsMu sync.Mutex
	availSlots := int64(0) // saturated initially!
	var dispatchedMu sync.Mutex
	var dispatchedOrder []int64

	mockCluster := session.NewMockCluster(t)
	mockCluster.EXPECT().QuerySlot().RunAndReturn(func() map[int64]*session.WorkerSlots {
		slotsMu.Lock()
		defer slotsMu.Unlock()
		return map[int64]*session.WorkerSlots{
			1: {NodeID: 1, AvailableSlots: availSlots},
		}
	}).Maybe()
	mockCluster.EXPECT().CreateCompaction(int64(1), mock.Anything, int64(10), mock.Anything).RunAndReturn(
		func(_ int64, p *datapb.CompactionPlan, _ int64, _ taskcommon.Resource) error {
			dispatchedMu.Lock()
			dispatchedOrder = append(dispatchedOrder, p.GetPlanID())
			dispatchedMu.Unlock()
			slotsMu.Lock()
			availSlots = 0
			slotsMu.Unlock()
			return nil
		},
	).Maybe()
	mockCluster.EXPECT().QueryCompaction(int64(1), mock.Anything).RunAndReturn(
		func(_ int64, req *datapb.CompactionStateRequest) (*datapb.CompactionPlanResult, error) {
			return &datapb.CompactionPlanResult{PlanID: req.GetPlanID(), State: datapb.CompactionTaskState_executing}, nil
		},
	).Maybe()

	scope := &clusteringpb.ClusterScope{CollectionId: 10, PartitionId: 20, Channel: "ch-1", FieldId: 101}
	ref := &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 2, Path: "files/cluster_snapshot/10/20/ch-1/101/1/2-a/snapshot"}

	l2Proto := &datapb.CompactionTask{
		PlanID:                 101,
		TriggerID:              1,
		Type:                   datapb.CompactionType_ClusterShuffleCompaction,
		State:                  datapb.CompactionTaskState_pipelining,
		CollectionID:           10,
		PartitionID:            20,
		Channel:                "ch-1",
		Schema:                 schema,
		ClusteringKeyField:     ckField,
		InputSegments:          []int64{5001},
		PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 6001, End: 6005},
		TargetClusterGroupIds:  []int64{701},
		RouteSnapshot:          ref,
	}
	l1Proto := &datapb.CompactionTask{
		PlanID:                 202, // Higher PlanID (newer) than L2 Shuffle 101!
		TriggerID:              2,
		Type:                   datapb.CompactionType_ClusterShuffleCompaction,
		State:                  datapb.CompactionTaskState_pipelining,
		CollectionID:           10,
		PartitionID:            20,
		Channel:                "ch-1",
		Schema:                 schema,
		ClusteringKeyField:     ckField,
		InputSegments:          []int64{5002},
		PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 6010, End: 6015},
		TargetClusterGroupIds:  nil,
		RouteSnapshot:          ref,
	}
	require.NoError(t, taskMeta.SaveCompactionTask(ctx, l2Proto))
	require.NoError(t, taskMeta.SaveCompactionTask(ctx, l1Proto))

	sched := globaltask.NewGlobalTaskScheduler(ctx, mockCluster)
	l2Task := ctask.NewClusterShuffleTask(l2Proto, alloc, mt, taskMeta, handler, vm)
	l1Task := ctask.NewClusterShuffleTask(l1Proto, alloc, mt, taskMeta, handler, vm)
	// Both L2 (101) and newer L1 (202) enter GlobalScheduler while DataNode slots are 0.
	sched.Enqueue(l2Task)
	sched.Enqueue(l1Task)
	sched.Start()
	defer sched.Stop()

	time.Sleep(50 * time.Millisecond)
	dispatchedMu.Lock()
	require.Empty(t, dispatchedOrder)
	dispatchedMu.Unlock()

	// Free capacity for ONE task first: newer L1 Shuffle (PlanID 202) MUST dispatch ahead of older L2 Shuffle (PlanID 101)!
	slotsMu.Lock()
	availSlots = l1Task.GetTaskSlot()
	slotsMu.Unlock()
	require.Eventually(t, func() bool {
		dispatchedMu.Lock()
		defer dispatchedMu.Unlock()
		return len(dispatchedOrder) == 1
	}, 2*time.Second, 15*time.Millisecond)

	dispatchedMu.Lock()
	require.Equal(t, []int64{202}, dispatchedOrder, "newer L1 Shuffle must dispatch ahead of older queued L2 Shuffle when slots free up")
	dispatchedMu.Unlock()

	// Free capacity again: queued L2 Shuffle (PlanID 101) dispatches second!
	slotsMu.Lock()
	availSlots = l2Task.GetTaskSlot()
	slotsMu.Unlock()
	require.Eventually(t, func() bool {
		dispatchedMu.Lock()
		defer dispatchedMu.Unlock()
		return len(dispatchedOrder) == 2
	}, 2*time.Second, 15*time.Millisecond)

	dispatchedMu.Lock()
	require.Equal(t, []int64{202, 101}, dispatchedOrder)
	dispatchedMu.Unlock()
}

func TestMixCompactionBucketsStrictlyByStaticClusterGroupIDZeroIO(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	mt, _, err := index.NewMemoryMetaWithIndex(t)
	require.NoError(t, err)

	schema := &schemapb.CollectionSchema{
		Name: "mix_static_group_coll",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{
				FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, IsClusteringKey: true,
				TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "4"}},
			},
		},
	}
	mt.AddCollection(&meta.CollectionInfo{ID: 77, Schema: schema, Partitions: []int64{88}, VChannelNames: []string{"ch-1"}})

	for _, s := range []*datapb.SegmentInfo{
		{ID: 1, CollectionID: 77, PartitionID: 88, InsertChannel: "ch-1", Level: datapb.SegmentLevel_L2, State: commonpb.SegmentState_Flushed, IsSorted: true, NumOfRows: 100, ClusterGroupId: 901, ClusterSnapshotVersion: 1},
		{ID: 2, CollectionID: 77, PartitionID: 88, InsertChannel: "ch-1", Level: datapb.SegmentLevel_L2, State: commonpb.SegmentState_Flushed, IsSorted: true, NumOfRows: 5000, ClusterGroupId: 901, ClusterSnapshotVersion: 3},
		{ID: 3, CollectionID: 77, PartitionID: 88, InsertChannel: "ch-1", Level: datapb.SegmentLevel_L2, State: commonpb.SegmentState_Flushed, IsSorted: true, NumOfRows: 5000, ClusterGroupId: 901, ClusterSnapshotVersion: 3},
		{ID: 4, CollectionID: 77, PartitionID: 88, InsertChannel: "ch-1", Level: datapb.SegmentLevel_L2, State: commonpb.SegmentState_Flushed, IsSorted: true, NumOfRows: 2000, ClusterGroupId: 902, ClusterSnapshotVersion: 1},
		{ID: 5, CollectionID: 77, PartitionID: 88, InsertChannel: "ch-1", Level: datapb.SegmentLevel_L2, State: commonpb.SegmentState_Flushed, IsSorted: true, NumOfRows: 3000, ClusterGroupId: 902, ClusterSnapshotVersion: 3},
	} {
		s.StartPosition = &msgpb.MsgPosition{Timestamp: 2000}
		s.DmlPosition = &msgpb.MsgPosition{Timestamp: 2000}
		s.Binlogs = []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: s.ID, LogSize: 1024, MemorySize: 1024}}}}
		require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(s)))
	}
	// Candidate selection is 100% pure-memory zero-I/O with nil ChunkManager and nil DataViewManager.
	mt.ChunkManager = nil
	mt.DataViewManager = nil

	tr := &compactionTrigger{meta: mt}
	for _, force := range []bool{false, true} {
		buckets, err := tr.getCandidates(NewCompactionSignal().WithCollectionID(77).WithPartitionID(88).WithChannel("ch-1").WithIsForce(force))
		require.NoError(t, err)
		require.Len(t, buckets, 2)
		for _, b := range buckets {
			if b.Segments[0].GetClusterGroupId() == 901 {
				require.Len(t, b.Segments, 3)
			} else {
				require.EqualValues(t, 902, b.Segments[0].GetClusterGroupId())
				require.Len(t, b.Segments, 2)
			}
		}
	}
}

func TestClusterIndexPKLookupNoSortPipeline(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	pt.Save(pt.DataCoordCfg.EnableCompaction.Key, "true")
	pt.Save(pt.DataCoordCfg.EnableAutoCompaction.Key, "true")
	pt.Save(pt.DataCoordCfg.ClusterIndexEnable.Key, "true")
	pt.Save(pt.DataCoordCfg.ClusterIndexAutoEnable.Key, "true")
	pt.Save(pt.DataCoordCfg.SegmentChangeEnabled.Key, "true")
	t.Cleanup(func() {
		pt.Reset(pt.DataCoordCfg.EnableCompaction.Key)
		pt.Reset(pt.DataCoordCfg.EnableAutoCompaction.Key)
		pt.Reset(pt.DataCoordCfg.ClusterIndexEnable.Key)
		pt.Reset(pt.DataCoordCfg.ClusterIndexAutoEnable.Key)
		pt.Reset(pt.DataCoordCfg.SegmentChangeEnabled.Key)
	})
	ctx := context.Background()

	mt, dm, err := index.NewMemoryMetaWithIndex(t)
	require.NoError(t, err)
	mt.ChunkManager = storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	mt.DataViewManager = dataview.NewManager(mt.Catalog, mt.LoadableProjection)

	coll := &meta.CollectionInfo{
		ID:         91,
		Partitions: []int64{92},
		VChannelNames: []string{
			"ch-pk",
		},
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true},
			},
		},
	}
	mt.AddCollection(coll)

	// 1. Unsorted flushed L1 segment is immediately eligible for ClusterShuffle without waiting for L1 SortCompaction or L1 STL_SORT.
	l1Seg := meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 1001, CollectionID: 91, PartitionID: 92, InsertChannel: "ch-pk",
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1,
		IsSorted: false, NumOfRows: 500,
		Binlogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 1, LogSize: 1024, MemorySize: 1024}}}},
	})
	require.NoError(t, mt.AddSegment(ctx, l1Seg))

	_, err = mt.DataViewManager.RecomputeNow(ctx, 91, mt.LoadableProjection)
	require.NoError(t, err)

	scope := &clusteringpb.ClusterScope{CollectionId: 91, PartitionId: 92, Channel: "ch-pk", FieldId: 101}
	snapPath := metautil.BuildClusterStatsSnapshotAttemptPath(mt.ChunkManager.RootPath(), 91, 92, "ch-pk", 101, 1, 1, "att1")
	rng := &clusteringpb.ScalarGroupRange{GroupId: 501}
	snapMeta := &clusteringpb.ClusterStatsSnapshot{
		FormatVersion:  clusterutil.SnapshotFormatVersion,
		Version:        1,
		AnalyzeVersion: 1,
		Scope:          scope,
		DataType:       schemapb.DataType_Int64,
		AnalyzeTime:    1000,
		Groups: []*clusteringpb.GroupState{
			{GroupId: 501, GroupTotalRows: 500, ScalarRange: rng},
		},
		Spec: &clusteringpb.ClusterStatsSnapshot_Scalar{
			Scalar: &clusteringpb.ScalarClusterSpec{
				Ranges: []*clusteringpb.ScalarGroupRange{rng},
			},
		},
	}
	parsedSnap, err := clusterutil.NewSnapshot(snapMeta)
	require.NoError(t, err)
	snapBytes, err := parsedSnap.MarshalBinary()
	require.NoError(t, err)
	require.NoError(t, mt.ChunkManager.Write(ctx, snapPath, snapBytes))
	ref := &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 1, Path: snapPath}
	require.NoError(t, mt.DataViewManager.UpdateClusterStatsSnapshot(ctx, nil, ref))

	handler := meta.NewNMockHandler(t)
	handler.EXPECT().GetCollection(mock.Anything, int64(91)).Return(coll, nil).Maybe()
	alloc := meta.NewMockAllocator(t)
	alloc.EXPECT().AllocID(mock.Anything).Return(int64(9001), nil).Maybe()
	alloc.EXPECT().AllocN(mock.Anything).Return(int64(10000), int64(11000), nil).Maybe()

	clusterPol := policy.NewClusterIndexPolicy(mt, dm.IndexMeta, alloc, handler)
	events, err := clusterPol.Trigger(ctx)
	require.NoError(t, err)
	require.Len(t, events[policy.TriggerTypeClusterShuffle], 1, "ClusterIndexPolicy must select unsorted L1 with STL_SORT")

	// 2. Stage unsorted L2 output from ClusterShuffleCompaction: SingleCompactionPolicy must schedule 0 SortCompaction tasks!
	shuffleTask := &datapb.CompactionTask{
		PlanID: 7001, Type: datapb.CompactionType_ClusterShuffleCompaction,
		CollectionID: 91, PartitionID: 92, Channel: "ch-pk",
		ClusteringKeyField: coll.Schema.Fields[1], Schema: coll.Schema,
		InputSegments: []int64{1001}, RouteSnapshot: ref,
	}
	staged, err := mt.StageClusterCompactionResult(ctx, shuffleTask, &datapb.CompactionPlanResult{
		PlanID: 7001, State: datapb.CompactionTaskState_completed,
		Segments: []*datapb.CompactionSegment{{
			SegmentID: 2001, NumOfRows: 500, IsSorted: false,
			ClusterGroupId: 501, ClusterSnapshotVersion: 1,
			InsertLogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 2, LogSize: 1024, MemorySize: 1024}}}},
		}},
	})
	require.NoError(t, err)
	require.Equal(t, []int64{2001}, staged.NewSegmentIDs)

	single := policy.NewSingleCompactionPolicy(mt, dm.IndexMeta, alloc, handler)
	require.Nil(t, single.TriggerSegmentSortCompaction(ctx, 2001), "staged Cluster L2 output must use STL_SORT instead of SortCompaction")

	// 3. Once STL_SORT finishes on L2 segment 2001 and segment becomes visible, L2 MixCompaction selects it directly without IsSorted!
	l2Seg := mt.GetHealthySegment(ctx, 2001)
	require.NotNil(t, l2Seg)
	dm.IndexMeta.UpdateSegmentIndex(&model.SegmentIndex{
		CollectionID: 91, PartitionID: 92, SegmentID: 2001, IndexID: -100, BuildID: 5002,
		IndexType: "STL_SORT", IndexState: commonpb.IndexState_Finished, IndexFileKeys: []string{"pk1"},
	})
	require.True(t, mt.PrepareReadiness(coll).Ready(l2Seg), "unsorted L2 with STL_SORT satisfies full segment readiness")
	l2Seg.IsInvisible = false
	require.True(t, policy.IsMixCompactionSelectable(mt, l2Seg), "published unsorted L2 with STL_SORT is selectable for L2 MixCompaction")
}

func TestInspectorDekkerPostSaveShuffleRouteSnapshotFence(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	mt.ChunkManager = storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	mt.DataViewManager = dataview.NewManager(mt.Catalog, nil)

	ckField := &schemapb.FieldSchema{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, IsClusteringKey: true, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "4"}}}
	schema := &schemapb.CollectionSchema{
		Name: "post_save_fence_coll",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			ckField,
		},
	}
	mt.AddCollection(&meta.CollectionInfo{ID: 77, Schema: schema, Partitions: []int64{88}, VChannelNames: []string{"ch-1"}})
	_, err = mt.DataViewManager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{CollectionID: 77, VChannels: []string{"ch-1"}})
	require.NoError(t, err)
	for _, s := range []*datapb.SegmentInfo{
		{ID: 1, CollectionID: 77, PartitionID: 88, InsertChannel: "ch-1", Level: datapb.SegmentLevel_L2, State: commonpb.SegmentState_Flushed, IsSorted: true, NumOfRows: 1000, ClusterGroupId: 901, ClusterSnapshotVersion: 1, Binlogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 1, LogSize: 1024, MemorySize: 1024}}}}},
		{ID: 3, CollectionID: 77, PartitionID: 88, InsertChannel: "ch-1", Level: datapb.SegmentLevel_L1, State: commonpb.SegmentState_Flushed, IsSorted: true, NumOfRows: 1000, Binlogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 3, LogSize: 1024, MemorySize: 1024}}}}},
	} {
		require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(s)))
	}
	_, err = mt.DataViewManager.RecomputeNow(ctx, 77, mt.LoadableProjection)
	require.NoError(t, err)

	scope := &clusteringpb.ClusterScope{CollectionId: 77, PartitionId: 88, Channel: "ch-1", FieldId: 101}
	v2Path := metautil.BuildClusterStatsSnapshotAttemptPath(mt.ChunkManager.RootPath(), 77, 88, "ch-1", 101, 100, 2, "att2")
	v3Path := metautil.BuildClusterStatsSnapshotAttemptPath(mt.ChunkManager.RootPath(), 77, 88, "ch-1", 101, 100, 3, "att3")
	v2Ref := writeSchedulingVectorSnapshot(t, mt.ChunkManager, scope, v2Path, 100, 2, 1000, []*clusteringpb.GroupState{
		{GroupId: 901, TotalCentroids: 2, GroupTotalRows: 2000, CrossGroupRatio: 0.50, CrossClusterRatio: 0.50},
	})
	v3Ref := writeSchedulingVectorSnapshot(t, mt.ChunkManager, scope, v3Path, 100, 3, 1000, []*clusteringpb.GroupState{
		{GroupId: 901, TotalCentroids: 2, GroupTotalRows: 2000, CrossGroupRatio: 0.50, CrossClusterRatio: 0.50},
	})
	require.NoError(t, mt.DataViewManager.UpdateClusterStatsSnapshot(ctx, nil, v2Ref))

	taskMeta, err := ctask.NewCompactionTaskMeta(ctx, mt.Catalog)
	require.NoError(t, err)
	alloc := allocator.NewMockAllocator(t)
	alloc.EXPECT().AllocN(mock.Anything).Return(int64(10000), int64(11000), nil).Maybe()
	// Advance DataView from v2Ref -> v3Ref AFTER pre-save check passes and BEFORE post-save Dekker fence runs!
	alloc.EXPECT().AllocTimestamp(mock.Anything).RunAndReturn(func(context.Context) (uint64, error) {
		require.NoError(t, mt.DataViewManager.UpdateClusterStatsSnapshot(ctx, v2Ref, v3Ref))
		return 1000, nil
	}).Once()
	scheduler := globaltask.NewMockGlobalScheduler(t)
	inspector := NewCompactionInspector(mt, taskMeta, nil, nil, nil, nil, nil, alloc, nil, scheduler, nil, nil)
	defer inspector.Stop()

	// 1. Mid-flight snapshot advance (v2 -> v3 between precheck and post-save fence) MUST roll back persisted task and IsCompacting!
	err = inspector.EnqueueCompaction(&datapb.CompactionTask{
		PlanID: 9701, TriggerID: 1, Type: datapb.CompactionType_ClusterShuffleCompaction,
		CollectionID: 77, PartitionID: 88, Channel: "ch-1", InputSegments: []int64{1},
		Schema: schema, ClusteringKeyField: ckField, TargetClusterGroupIds: []int64{901},
		RouteSnapshot: v2Ref,
	})
	require.ErrorIs(t, err, merr.ErrCompactionPlanConflict)
	require.False(t, mt.GetSegment(ctx, 1).IsCompacting, "post-save Dekker fence rejection must release segment 1 IsCompacting")
	require.EqualValues(t, 3, mt.PullClusterScopeInflight(scope, 3).MinInflightVersion,
		"dropped stale V=2 task must not leak into PullClusterScopeInflight")

	// 2. Pre-save DataView check: L1 Shuffle built against stale v2Ref while DataView is already at v3Ref MUST fail closed!
	err = inspector.EnqueueCompaction(&datapb.CompactionTask{
		PlanID: 9702, TriggerID: 2, Type: datapb.CompactionType_ClusterShuffleCompaction,
		CollectionID: 77, PartitionID: 88, Channel: "ch-1", InputSegments: []int64{3},
		Schema: schema, ClusteringKeyField: ckField,
		RouteSnapshot: v2Ref,
	})
	require.ErrorIs(t, err, merr.ErrCompactionPlanConflict)
	require.False(t, mt.GetSegment(ctx, 3).IsCompacting, "pre-save fence rejection must keep segment 3 IsCompacting=false")
	require.EqualValues(t, 3, mt.PullClusterScopeInflight(scope, 3).MinInflightVersion)
}
