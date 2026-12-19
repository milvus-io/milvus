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

package copysegment

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore"
	kvdatacoord "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

type stubCopyCluster struct {
	session.Cluster
	createCalled int
	queryFn      func(nodeID int64, in *datapb.QueryCopySegmentRequest) (*datapb.QueryCopySegmentResponse, error)
	dropFn       func(nodeID int64, taskID int64) error
	dropCalls    int
}

func (s *stubCopyCluster) CreateCopySegment(_ int64, _ *datapb.CopySegmentRequest, _ int64, _ bool, _ taskcommon.Resource) error {
	s.createCalled++
	return nil
}

func (s *stubCopyCluster) QueryCopySegment(nodeID int64, in *datapb.QueryCopySegmentRequest) (*datapb.QueryCopySegmentResponse, error) {
	if s.queryFn != nil {
		return s.queryFn(nodeID, in)
	}
	return nil, merr.WrapErrNodeNotFound(nodeID)
}

func (s *stubCopyCluster) DropCopySegment(nodeID int64, taskID int64) error {
	s.dropCalls++
	if s.dropFn != nil {
		return s.dropFn(nodeID, taskID)
	}
	return nil
}

type stubSnapshotUnpinner struct {
	SnapshotSource
	unpinned []int64
	released map[int64]bool
}

func (s *stubSnapshotUnpinner) UnpinSnapshot(_ context.Context, pinID int64) (int64, string, int, error) {
	if s.released == nil {
		s.released = make(map[int64]bool)
	}
	if s.released[pinID] {
		return 0, "", 0, nil
	}
	s.released[pinID] = true
	s.unpinned = append(s.unpinned, pinID)
	return 100, "snap", 0, nil
}

func (s *stubSnapshotUnpinner) IsPinActive(_ int64) bool { return false }

func newLegacyUpgradeTestEnv(t *testing.T) (context.Context, *meta.Meta, CopySegmentMeta, *stubSnapshotUnpinner) {
	t.Helper()
	paramtable.Init()
	ctx := t.Context()
	catalog := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "")
	store := metacache.NewMetaStore(catalog)
	m := &meta.Meta{
		Ctx:       ctx,
		Catalog:   catalog,
		Segments:  meta.NewSegmentsInfo(store),
		MetaStore: store,
	}
	unpinner := &stubSnapshotUnpinner{}
	copyMeta, err := NewCopySegmentMeta(ctx, catalog, m, nil, unpinner, nil)
	require.NoError(t, err)
	return ctx, m, copyMeta, unpinner
}

func TestLegacyUpgradeJobFailClosedAndPinReleased(t *testing.T) {
	for _, state := range []datapb.CopySegmentJobState{
		datapb.CopySegmentJobState_CopySegmentJobPending,
		datapb.CopySegmentJobState_CopySegmentJobExecuting,
	} {
		t.Run(state.String(), func(t *testing.T) {
			ctx, m, copyMeta, unpinner := newLegacyUpgradeTestEnv(t)
			job := &Job{
				CopySegmentJob: &datapb.CopySegmentJob{
					JobId:             501,
					CollectionId:      200,
					State:             state,
					CreatesCollection: false,
					PinId:             77,
					IdMappings: []*datapb.CopySegmentIDMapping{
						{SourceSegmentId: 1, TargetSegmentId: 101, PartitionId: 10},
					},
				},
				Tr: timerecord.NewTimeRecorder("legacy"),
			}
			require.NoError(t, copyMeta.AddJob(ctx, job))
			checker := NewCopySegmentChecker(ctx, m, nil, nil, copyMeta).(*Checker)
			checker.SnapshotSource = unpinner

			if state == datapb.CopySegmentJobState_CopySegmentJobPending {
				checker.checkPendingJob(job)
			} else {
				checker.checkCopyingJob(job)
			}

			updated := copyMeta.GetJob(ctx, 501)
			require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobFailed, updated.GetState())
			require.Contains(t, updated.GetReason(), "drop the incomplete target collection")
			require.Equal(t, []int64{77}, unpinner.unpinned)
		})
	}
}

func TestLegacyUpgradeCreateAndSyncTaskRejected(t *testing.T) {
	ctx, m, copyMeta, unpinner := newLegacyUpgradeTestEnv(t)
	require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:            101,
		CollectionID:  200,
		PartitionID:   10,
		InsertChannel: "ch1",
		State:         commonpb.SegmentState_Importing,
		IsImporting:   true,
	})))

	// Case 1: CreateTaskOnWorker rejects Pending task for legacy job without worker RPC.
	pendingJob := &Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:             601,
			CollectionId:      200,
			State:             datapb.CopySegmentJobState_CopySegmentJobExecuting,
			CreatesCollection: false,
			PinId:             88,
			IdMappings:        []*datapb.CopySegmentIDMapping{{SourceSegmentId: 1, TargetSegmentId: 101, PartitionId: 10}},
		},
		Tr: timerecord.NewTimeRecorder("legacy-pending"),
	}
	require.NoError(t, copyMeta.AddJob(ctx, pendingJob))
	pendingTask := &Task{Ctx: ctx, CopyMeta: copyMeta, Meta: m, Tr: timerecord.NewTimeRecorder("t1"), Times: taskcommon.NewTimes()}
	pendingTask.Task.Store(&datapb.CopySegmentTask{
		TaskId:       6001,
		JobId:        601,
		CollectionId: 200,
		State:        datapb.CopySegmentTaskState_CopySegmentTaskPending,
		NodeId:       meta.NullNodeID,
		IdMappings:   pendingJob.GetIdMappings(),
	})
	require.NoError(t, copyMeta.AddTask(ctx, pendingTask))

	cluster := &stubCopyCluster{}
	pendingTask.CreateTaskOnWorker(11, cluster, taskcommon.Resource{})
	require.Zero(t, cluster.createCalled)
	require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskFailed, copyMeta.GetTask(ctx, 6001).GetState())
	require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobFailed, copyMeta.GetJob(ctx, 601).GetState())
	require.Contains(t, unpinner.unpinned, int64(88))

	// Case 2: SyncCopySegmentTask rejects late DataNode Completed reply for legacy job.
	inProgJob := &Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:             602,
			CollectionId:      200,
			State:             datapb.CopySegmentJobState_CopySegmentJobExecuting,
			CreatesCollection: false,
			PinId:             89,
			IdMappings:        []*datapb.CopySegmentIDMapping{{SourceSegmentId: 1, TargetSegmentId: 101, PartitionId: 10}},
		},
		Tr: timerecord.NewTimeRecorder("legacy-sync"),
	}
	require.NoError(t, copyMeta.AddJob(ctx, inProgJob))
	inProgTask := &Task{Ctx: ctx, CopyMeta: copyMeta, Meta: m, Tr: timerecord.NewTimeRecorder("t2"), Times: taskcommon.NewTimes()}
	inProgTask.Task.Store(&datapb.CopySegmentTask{
		TaskId:       6002,
		JobId:        602,
		CollectionId: 200,
		State:        datapb.CopySegmentTaskState_CopySegmentTaskInProgress,
		NodeId:       11,
		IdMappings:   inProgJob.GetIdMappings(),
	})
	require.NoError(t, copyMeta.AddTask(ctx, inProgTask))

	err := SyncCopySegmentTask(ctx, inProgTask, &datapb.QueryCopySegmentResponse{
		TaskID: 6002,
		State:  datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
		SegmentResults: []*datapb.CopySegmentResult{
			{SegmentId: 101, ImportedRows: 10},
		},
	}, copyMeta, m, nil)
	require.Error(t, err)
	require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskFailed, copyMeta.GetTask(ctx, 6002).GetState())
	require.True(t, copyMeta.GetTask(ctx, 6002).GetCleanupRequired())
	require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobFailed, copyMeta.GetJob(ctx, 602).GetState())
	require.Equal(t, commonpb.SegmentState_Importing, m.GetSegment(ctx, 101).GetState())
}

func TestLegacyFailedJobTwoPhaseRetirementAndDescendants(t *testing.T) {
	t.Run("phase 1 failure blocks phase 2 L0 retirement", func(t *testing.T) {
		ctx, m, copyMeta, _ := newLegacyUpgradeTestEnv(t)
		for _, info := range []*datapb.SegmentInfo{
			{ID: 102, CollectionID: 200, PartitionID: 10, InsertChannel: "ch1", Level: datapb.SegmentLevel_L1, State: commonpb.SegmentState_Flushed, IsImporting: false},
			{ID: 103, CollectionID: 200, PartitionID: -1, InsertChannel: "ch1", Level: datapb.SegmentLevel_L0, State: commonpb.SegmentState_Importing, IsImporting: true},
		} {
			require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(info)))
		}
		job := &Job{
			CopySegmentJob: &datapb.CopySegmentJob{
				JobId:             701,
				CollectionId:      200,
				State:             datapb.CopySegmentJobState_CopySegmentJobFailed,
				CreatesCollection: false,
				IdMappings: []*datapb.CopySegmentIDMapping{
					{SourceSegmentId: 2, TargetSegmentId: 102, PartitionId: 10},
					{SourceSegmentId: 3, TargetSegmentId: 103, PartitionId: -1},
				},
			},
			Tr: timerecord.NewTimeRecorder("legacy-retire-fail"),
		}
		require.NoError(t, copyMeta.AddJob(ctx, job))

		// Inspector.ProcessFailed must defer legacy segment retirement to Checker.
		failedTask := &Task{Ctx: ctx, CopyMeta: copyMeta, Meta: m, Tr: timerecord.NewTimeRecorder("t"), Times: taskcommon.NewTimes()}
		failedTask.Task.Store(&datapb.CopySegmentTask{
			TaskId:       7001,
			JobId:        701,
			CollectionId: 200,
			State:        datapb.CopySegmentTaskState_CopySegmentTaskFailed,
			NodeId:       meta.NullNodeID,
			IdMappings:   []*datapb.CopySegmentIDMapping{{SourceSegmentId: 3, TargetSegmentId: 103, PartitionId: -1}},
		})
		require.NoError(t, copyMeta.AddTask(ctx, failedTask))
		inspector := NewCopySegmentInspector(ctx, m, copyMeta, nil, nil).(*Inspector)
		inspector.ProcessFailed(failedTask)
		require.Equal(t, commonpb.SegmentState_Importing, m.GetSegment(ctx, 103).GetState())

		// Inject catalog failure when dropping non-L0 target 102 -> L0 target 103 MUST remain Importing.
		var origAlter func(context.Context, metastore.GenericCatalog, []*datapb.SegmentInfo, ...metastore.BinlogsIncrement) error
		failDrop := true
		patch := mockey.Mock(metastore.AlterSegments).Origin(&origAlter).To(
			func(ctx context.Context, c metastore.GenericCatalog, segs []*datapb.SegmentInfo, incs ...metastore.BinlogsIncrement) error {
				if failDrop {
					for _, s := range segs {
						if s.GetID() == 102 {
							return merr.ErrServiceUnavailable
						}
					}
				}
				return origAlter(ctx, c, segs, incs...)
			}).Build()
		defer patch.UnPatch()

		checker := NewCopySegmentChecker(ctx, m, nil, nil, copyMeta).(*Checker)
		checker.CheckFailedJob(job)
		require.Equal(t, commonpb.SegmentState_Flushed, m.GetSegment(ctx, 102).GetState())
		require.Equal(t, commonpb.SegmentState_Importing, m.GetSegment(ctx, 103).GetState(), "L0 must not be dropped while non-L0 Phase 1 failed")

		// Once Phase 1 succeeds, Phase 2 drops L0 and clears IsImporting.
		failDrop = false
		checker.CheckFailedJob(job)
		require.Equal(t, commonpb.SegmentState_Dropped, m.GetSegment(ctx, 102).GetState())
		require.Equal(t, commonpb.SegmentState_Dropped, m.GetSegment(ctx, 103).GetState())
		require.False(t, m.GetSegment(ctx, 103).GetIsImporting())
	})

	t.Run("concurrent SortCompaction during phase 1 blocks phase 2 until child retired", func(t *testing.T) {
		ctx, m, copyMeta, _ := newLegacyUpgradeTestEnv(t)
		for _, info := range []*datapb.SegmentInfo{
			{ID: 102, CollectionID: 200, PartitionID: 10, InsertChannel: "ch1", Level: datapb.SegmentLevel_L1, State: commonpb.SegmentState_Flushed, IsImporting: false},
			{ID: 103, CollectionID: 200, PartitionID: -1, InsertChannel: "ch1", Level: datapb.SegmentLevel_L0, State: commonpb.SegmentState_Importing, IsImporting: true},
		} {
			require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(info)))
		}
		job := &Job{
			CopySegmentJob: &datapb.CopySegmentJob{
				JobId:             702,
				CollectionId:      200,
				State:             datapb.CopySegmentJobState_CopySegmentJobFailed,
				CreatesCollection: false,
				IdMappings: []*datapb.CopySegmentIDMapping{
					{SourceSegmentId: 2, TargetSegmentId: 102, PartitionId: 10},
					{SourceSegmentId: 3, TargetSegmentId: 103, PartitionId: -1},
				},
			},
			Tr: timerecord.NewTimeRecorder("legacy-retire-race"),
		}
		require.NoError(t, copyMeta.AddJob(ctx, job))

		// Simulate SortCompaction committing child 104 (CompactionFrom=[102]) while Phase 1 retires 102.
		var origAlter func(context.Context, metastore.GenericCatalog, []*datapb.SegmentInfo, ...metastore.BinlogsIncrement) error
		injected := false
		patch := mockey.Mock(metastore.AlterSegments).Origin(&origAlter).To(
			func(ctx context.Context, c metastore.GenericCatalog, segs []*datapb.SegmentInfo, incs ...metastore.BinlogsIncrement) error {
				err := origAlter(ctx, c, segs, incs...)
				if err == nil && !injected {
					for _, s := range segs {
						if s.GetID() == 102 {
							injected = true
							m.Segments.SetSegment(104, meta.NewSegmentInfo(&datapb.SegmentInfo{
								ID: 104, CollectionID: 200, PartitionID: 10, InsertChannel: "ch1",
								Level: datapb.SegmentLevel_L1, State: commonpb.SegmentState_Flushed,
								CompactionFrom: []int64{102},
							}))
						}
					}
				}
				return err
			}).Build()
		defer patch.UnPatch()

		checker := NewCopySegmentChecker(ctx, m, nil, nil, copyMeta).(*Checker)
		// Tick 1: drops 102, post-Phase-1 re-scan catches newly committed 104 -> L0 103 stays Importing.
		checker.CheckFailedJob(job)
		require.Equal(t, commonpb.SegmentState_Dropped, m.GetSegment(ctx, 102).GetState())
		require.Equal(t, commonpb.SegmentState_Flushed, m.GetSegment(ctx, 104).GetState())
		require.Equal(t, commonpb.SegmentState_Importing, m.GetSegment(ctx, 103).GetState(), "post-Phase-1 re-scan must block L0 drop when a new descendant appears")

		// Tick 2: retires descendant 104, fresh re-scan sees zero live non-L0 -> retires L0 103.
		checker.CheckFailedJob(job)
		require.Equal(t, commonpb.SegmentState_Dropped, m.GetSegment(ctx, 104).GetState())
		require.Equal(t, commonpb.SegmentState_Dropped, m.GetSegment(ctx, 103).GetState())
		require.False(t, m.GetSegment(ctx, 103).GetIsImporting())
	})

	t.Run("mixed compaction descendant preserves user data and retires unpublished L0", func(t *testing.T) {
		ctx, m, copyMeta, _ := newLegacyUpgradeTestEnv(t)
		// 101 -> 104 (pure SortCompaction descendant, must be retired)
		// 102 + user 105 -> 106 (Dropped) -> 107 (transitive mixed descendant, must NOT be dropped)
		// 103 is an unpublished Importing L0 (invisible to queries/compaction); retiring it lets GC converge.
		for _, info := range []*datapb.SegmentInfo{
			{ID: 101, CollectionID: 200, PartitionID: 10, InsertChannel: "ch1", Level: datapb.SegmentLevel_L1, State: commonpb.SegmentState_Dropped},
			{ID: 102, CollectionID: 200, PartitionID: 10, InsertChannel: "ch1", Level: datapb.SegmentLevel_L1, State: commonpb.SegmentState_Flushed},
			{ID: 103, CollectionID: 200, PartitionID: -1, InsertChannel: "ch1", Level: datapb.SegmentLevel_L0, State: commonpb.SegmentState_Importing, IsImporting: true},
			{ID: 104, CollectionID: 200, PartitionID: 10, InsertChannel: "ch1", Level: datapb.SegmentLevel_L1, State: commonpb.SegmentState_Flushed, CompactionFrom: []int64{101}},
			{ID: 105, CollectionID: 200, PartitionID: 10, InsertChannel: "ch1", Level: datapb.SegmentLevel_L1, State: commonpb.SegmentState_Flushed},
			{ID: 106, CollectionID: 200, PartitionID: 10, InsertChannel: "ch1", Level: datapb.SegmentLevel_L1, State: commonpb.SegmentState_Dropped, CompactionFrom: []int64{102, 105}},
			{ID: 107, CollectionID: 200, PartitionID: 10, InsertChannel: "ch1", Level: datapb.SegmentLevel_L1, State: commonpb.SegmentState_Flushed, CompactionFrom: []int64{106}},
		} {
			require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(info)))
		}
		job := &Job{
			CopySegmentJob: &datapb.CopySegmentJob{
				JobId:             703,
				CollectionId:      200,
				State:             datapb.CopySegmentJobState_CopySegmentJobFailed,
				CreatesCollection: false,
				IdMappings: []*datapb.CopySegmentIDMapping{
					{SourceSegmentId: 1, TargetSegmentId: 101, PartitionId: 10},
					{SourceSegmentId: 2, TargetSegmentId: 102, PartitionId: 10},
					{SourceSegmentId: 3, TargetSegmentId: 103, PartitionId: -1},
				},
			},
			Tr: timerecord.NewTimeRecorder("legacy-retire-mixed-unpublished-l0"),
		}
		require.NoError(t, copyMeta.AddJob(ctx, job))

		checker := NewCopySegmentChecker(ctx, m, nil, nil, copyMeta).(*Checker)
		checker.CheckFailedJob(job)

		require.Equal(t, commonpb.SegmentState_Dropped, m.GetSegment(ctx, 102).GetState())
		require.Equal(t, commonpb.SegmentState_Dropped, m.GetSegment(ctx, 104).GetState())
		require.Equal(t, commonpb.SegmentState_Flushed, m.GetSegment(ctx, 105).GetState())
		require.Equal(t, commonpb.SegmentState_Flushed, m.GetSegment(ctx, 107).GetState())
		require.Equal(t, commonpb.SegmentState_Dropped, m.GetSegment(ctx, 103).GetState())
		require.False(t, m.GetSegment(ctx, 103).GetIsImporting())
	})

	t.Run("published L0 survives intermediate CompactionFrom GC and unblocks job GC", func(t *testing.T) {
		ctx, m, copyMeta, _ := newLegacyUpgradeTestEnv(t)
		// 102 + user 105 -> 106 (Dropped) -> 107 (Flushed); 103 is already published (Flushed && !IsImporting).
		// Ordinary L0 compaction owns 103 once the legacy job fails, even if 106 is physically GC'd.
		for _, info := range []*datapb.SegmentInfo{
			{ID: 102, CollectionID: 200, PartitionID: 10, InsertChannel: "ch1", Level: datapb.SegmentLevel_L1, State: commonpb.SegmentState_Flushed},
			{ID: 103, CollectionID: 200, PartitionID: -1, InsertChannel: "ch1", Level: datapb.SegmentLevel_L0, State: commonpb.SegmentState_Flushed, IsImporting: false},
			{ID: 105, CollectionID: 200, PartitionID: 10, InsertChannel: "ch1", Level: datapb.SegmentLevel_L1, State: commonpb.SegmentState_Flushed},
			{ID: 106, CollectionID: 200, PartitionID: 10, InsertChannel: "ch1", Level: datapb.SegmentLevel_L1, State: commonpb.SegmentState_Dropped, CompactionFrom: []int64{102, 105}},
			{ID: 107, CollectionID: 200, PartitionID: 10, InsertChannel: "ch1", Level: datapb.SegmentLevel_L1, State: commonpb.SegmentState_Flushed, CompactionFrom: []int64{106}},
		} {
			require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(info)))
		}
		job := &Job{
			CopySegmentJob: &datapb.CopySegmentJob{
				JobId:             705,
				CollectionId:      200,
				State:             datapb.CopySegmentJobState_CopySegmentJobFailed,
				CreatesCollection: false,
				CleanupTs:         tsoutil.ComposeTSByTime(time.Now().Add(-time.Hour)),
				IdMappings: []*datapb.CopySegmentIDMapping{
					{SourceSegmentId: 2, TargetSegmentId: 102, PartitionId: 10},
					{SourceSegmentId: 3, TargetSegmentId: 103, PartitionId: -1},
				},
			},
			Tr: timerecord.NewTimeRecorder("legacy-retire-mixed-published-l0"),
		}
		require.NoError(t, copyMeta.AddJob(ctx, job))
		l0Task := &Task{Ctx: ctx, CopyMeta: copyMeta, Meta: m, Tr: timerecord.NewTimeRecorder("t-l0"), Times: taskcommon.NewTimes()}
		l0Task.Task.Store(&datapb.CopySegmentTask{
			TaskId:       7051,
			JobId:        705,
			CollectionId: 200,
			State:        datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
			NodeId:       meta.NullNodeID,
			IdMappings:   []*datapb.CopySegmentIDMapping{{SourceSegmentId: 3, TargetSegmentId: 103, PartitionId: -1}},
		})
		require.NoError(t, copyMeta.AddTask(ctx, l0Task))

		checker := NewCopySegmentChecker(ctx, m, nil, nil, copyMeta).(*Checker)
		checker.CheckFailedJob(job)
		require.Equal(t, commonpb.SegmentState_Dropped, m.GetSegment(ctx, 102).GetState())
		require.Equal(t, commonpb.SegmentState_Flushed, m.GetSegment(ctx, 105).GetState())
		require.Equal(t, commonpb.SegmentState_Flushed, m.GetSegment(ctx, 107).GetState())
		require.Equal(t, commonpb.SegmentState_Flushed, m.GetSegment(ctx, 103).GetState())

		// Physically GC intermediate segment 106 and rerun checker: published L0 103 must stay Flushed.
		require.NoError(t, m.DropSegment(ctx, 106))
		checker.CheckFailedJob(job)
		require.Equal(t, commonpb.SegmentState_Flushed, m.GetSegment(ctx, 103).GetState(), "published L0 must not be dropped after intermediate CompactionFrom segment is GC'd")

		// Job GC still waits for non-L0 target 102, then succeeds without blocking on handed-off L0 103.
		checker.checkGC(job)
		require.NotNil(t, copyMeta.GetJob(ctx, 705))
		require.NoError(t, m.DropSegment(ctx, 102))
		checker.checkGC(job)
		require.Nil(t, copyMeta.GetTask(ctx, 7051))
		require.Nil(t, copyMeta.GetJob(ctx, 705))
		require.Equal(t, commonpb.SegmentState_Flushed, m.GetSegment(ctx, 103).GetState())
	})

	t.Run("pure multi-hop descendant classification is order independent", func(t *testing.T) {
		ctx, m, copyMeta, _ := newLegacyUpgradeTestEnv(t)
		// A=201, B=202 belong to job; C=203 <- [A]; D=204 <- [B, C]; L0=205.
		// Even if D is encountered before C during iteration, Pass 1 must classify
		// both C and D as pure descendants and retire them before L0 205.
		for _, info := range []*datapb.SegmentInfo{
			{ID: 201, CollectionID: 200, PartitionID: 10, InsertChannel: "ch1", Level: datapb.SegmentLevel_L1, State: commonpb.SegmentState_Dropped},
			{ID: 202, CollectionID: 200, PartitionID: 10, InsertChannel: "ch1", Level: datapb.SegmentLevel_L1, State: commonpb.SegmentState_Dropped},
			{ID: 204, CollectionID: 200, PartitionID: 10, InsertChannel: "ch1", Level: datapb.SegmentLevel_L1, State: commonpb.SegmentState_Flushed, CompactionFrom: []int64{202, 203}},
			{ID: 203, CollectionID: 200, PartitionID: 10, InsertChannel: "ch1", Level: datapb.SegmentLevel_L1, State: commonpb.SegmentState_Dropped, CompactionFrom: []int64{201}},
			{ID: 205, CollectionID: 200, PartitionID: -1, InsertChannel: "ch1", Level: datapb.SegmentLevel_L0, State: commonpb.SegmentState_Importing, IsImporting: true},
		} {
			require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(info)))
		}
		job := &Job{
			CopySegmentJob: &datapb.CopySegmentJob{
				JobId:             704,
				CollectionId:      200,
				State:             datapb.CopySegmentJobState_CopySegmentJobFailed,
				CreatesCollection: false,
				IdMappings: []*datapb.CopySegmentIDMapping{
					{SourceSegmentId: 1, TargetSegmentId: 201, PartitionId: 10},
					{SourceSegmentId: 2, TargetSegmentId: 202, PartitionId: 10},
					{SourceSegmentId: 3, TargetSegmentId: 205, PartitionId: -1},
				},
			},
			Tr: timerecord.NewTimeRecorder("legacy-order-independent"),
		}
		require.NoError(t, copyMeta.AddJob(ctx, job))

		checker := NewCopySegmentChecker(ctx, m, nil, nil, copyMeta).(*Checker)
		checker.CheckFailedJob(job)
		require.Equal(t, commonpb.SegmentState_Dropped, m.GetSegment(ctx, 204).GetState())
		require.Equal(t, commonpb.SegmentState_Dropped, m.GetSegment(ctx, 205).GetState())
	})
}

func TestLegacyAndMasterFailedJobGCBarrier(t *testing.T) {
	t.Run("legacy failed job with 0 tasks waits for job targets and descendants", func(t *testing.T) {
		ctx, m, copyMeta, _ := newLegacyUpgradeTestEnv(t)
		require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 201, CollectionID: 200, PartitionID: 10, InsertChannel: "ch1",
			Level: datapb.SegmentLevel_L1, State: commonpb.SegmentState_Importing, IsImporting: true,
		})))
		require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 202, CollectionID: 200, PartitionID: 10, InsertChannel: "ch1",
			Level: datapb.SegmentLevel_L1, State: commonpb.SegmentState_Flushed, CompactionFrom: []int64{201},
		})))
		job := &Job{
			CopySegmentJob: &datapb.CopySegmentJob{
				JobId:             801,
				CollectionId:      200,
				State:             datapb.CopySegmentJobState_CopySegmentJobFailed,
				CreatesCollection: false,
				CleanupTs:         tsoutil.ComposeTSByTime(time.Now().Add(-time.Hour)),
				IdMappings:        []*datapb.CopySegmentIDMapping{{SourceSegmentId: 1, TargetSegmentId: 201, PartitionId: 10}},
			},
			Tr: timerecord.NewTimeRecorder("legacy-gc"),
		}
		require.NoError(t, copyMeta.AddJob(ctx, job))

		checker := NewCopySegmentChecker(ctx, m, nil, nil, copyMeta).(*Checker)
		checker.checkGC(job)
		require.NotNil(t, copyMeta.GetJob(ctx, 801))

		require.NoError(t, m.DropSegment(ctx, 201))
		checker.checkGC(job)
		require.NotNil(t, copyMeta.GetJob(ctx, 801))

		require.NoError(t, m.DropSegment(ctx, 202))
		checker.checkGC(job)
		require.Nil(t, copyMeta.GetJob(ctx, 801))
	})

	t.Run("master CreatesCollection=true failed job with 0 tasks is not deadlocked by legacy barrier", func(t *testing.T) {
		ctx, m, copyMeta, _ := newLegacyUpgradeTestEnv(t)
		require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 211, CollectionID: 200, PartitionID: 10, InsertChannel: "ch1",
			Level: datapb.SegmentLevel_L1, State: commonpb.SegmentState_Importing, IsImporting: true,
		})))
		job := &Job{
			CopySegmentJob: &datapb.CopySegmentJob{
				JobId:             802,
				CollectionId:      200,
				State:             datapb.CopySegmentJobState_CopySegmentJobFailed,
				CreatesCollection: true,
				CleanupTs:         tsoutil.ComposeTSByTime(time.Now().Add(-time.Hour)),
				IdMappings:        []*datapb.CopySegmentIDMapping{{SourceSegmentId: 1, TargetSegmentId: 211, PartitionId: 10}},
			},
			Tr: timerecord.NewTimeRecorder("master-0task-gc"),
		}
		require.NoError(t, copyMeta.AddJob(ctx, job))

		checker := NewCopySegmentChecker(ctx, m, nil, nil, copyMeta).(*Checker)
		checker.checkGC(job)
		require.Nil(t, copyMeta.GetJob(ctx, 802), "0-task failed master job must be GC'd so bulkimport orphan sweeper can reclaim pre-registered targets")
	})
}

func TestLegacyCompletedAndFailedTaskNodeReleaseUnblocksGC(t *testing.T) {
	ctx, m, _, unpinner := newLegacyUpgradeTestEnv(t)

	// Persist raw 3.0.8 catalog records: Executing legacy job + Completed task with NodeId=10
	// (3.0.8 DropTaskOnWorker never cleared NodeId after task completion).
	require.NoError(t, m.Catalog.Update(ctx, metastore.SaveCopySegmentJob(&datapb.CopySegmentJob{
		JobId:             901,
		CollectionId:      200,
		State:             datapb.CopySegmentJobState_CopySegmentJobExecuting,
		CreatesCollection: false,
		PinId:             91,
	})))
	require.NoError(t, m.Catalog.Update(ctx, metastore.SaveCopySegmentTask(&datapb.CopySegmentTask{
		TaskId:       9001,
		JobId:        901,
		CollectionId: 200,
		State:        datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
		NodeId:       10,
	})))
	require.NoError(t, m.Catalog.Update(ctx, metastore.SaveCopySegmentTask(&datapb.CopySegmentTask{
		TaskId:       9002,
		JobId:        901,
		CollectionId: 200,
		State:        datapb.CopySegmentTaskState_CopySegmentTaskFailed,
		NodeId:       10,
	})))

	// Reload as after upgrading DataCoord from 3.0.8 to master.
	copyMeta, err := NewCopySegmentMeta(ctx, m.Catalog, m, nil, unpinner, nil)
	require.NoError(t, err)

	checker := NewCopySegmentChecker(ctx, m, nil, nil, copyMeta).(*Checker)
	checker.SnapshotSource = unpinner
	checker.checkCopyingJob(copyMeta.GetJob(ctx, 901))
	require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobFailed, copyMeta.GetJob(ctx, 901).GetState())

	// Make CleanupTs expired.
	require.NoError(t, copyMeta.UpdateJob(ctx, 901, func(j CopySegmentJob) {
		j.(*Job).CleanupTs = tsoutil.ComposeTSByTime(time.Now().Add(-time.Hour))
	}))

	// Before Inspector releases worker assignments, checkGC cannot delete tasks with NodeId=10.
	checker.checkGC(copyMeta.GetJob(ctx, 901))
	require.NotNil(t, copyMeta.GetJob(ctx, 901))

	// Dead upgraded DataNode returns ErrNodeNotFound on Query/Drop.
	deadCluster := &stubCopyCluster{
		queryFn: func(nodeID int64, _ *datapb.QueryCopySegmentRequest) (*datapb.QueryCopySegmentResponse, error) {
			return nil, merr.WrapErrNodeNotFound(nodeID)
		},
		dropFn: func(nodeID int64, _ int64) error {
			return merr.WrapErrNodeNotFound(nodeID)
		},
	}

	// QueryTaskOnWorker on a lost worker never resurrects a Failed task to Pending.
	copyMeta.GetTask(ctx, 9002).(*Task).QueryTaskOnWorker(deadCluster)
	require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskFailed, copyMeta.GetTask(ctx, 9002).GetState())
	require.Equal(t, int64(meta.NullNodeID), copyMeta.GetTask(ctx, 9002).GetNodeId())

	// Inspector.runCleanupOnce() releases lingering NodeId=10 on Completed task 9001 without altering state.
	inspector := NewCopySegmentInspector(ctx, m, copyMeta, nil, deadCluster).(*Inspector)
	inspector.runCleanupOnce(ctx)
	require.Equal(t, 1, deadCluster.dropCalls)
	require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskCompleted, copyMeta.GetTask(ctx, 9001).GetState())
	require.Equal(t, int64(meta.NullNodeID), copyMeta.GetTask(ctx, 9001).GetNodeId())

	// Now checkGC removes both tasks and the legacy job cleanly.
	checker.checkGC(copyMeta.GetJob(ctx, 901))
	require.Nil(t, copyMeta.GetTask(ctx, 9001))
	require.Nil(t, copyMeta.GetTask(ctx, 9002))
	require.Nil(t, copyMeta.GetJob(ctx, 901))
}

func TestInspectorDoesNotPrematurelyDropMasterTaskWorker(t *testing.T) {
	ctx, m, copyMeta, _ := newLegacyUpgradeTestEnv(t)
	job := &Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:             910,
			CollectionId:      200,
			State:             datapb.CopySegmentJobState_CopySegmentJobFailed,
			CreatesCollection: true,
		},
		Tr: timerecord.NewTimeRecorder("master-failed"),
	}
	require.NoError(t, copyMeta.AddJob(ctx, job))

	failedTask := &Task{Ctx: ctx, CopyMeta: copyMeta, Meta: m, Tr: timerecord.NewTimeRecorder("t-master"), Times: taskcommon.NewTimes()}
	failedTask.Task.Store(&datapb.CopySegmentTask{
		TaskId:       9101,
		JobId:        910,
		CollectionId: 200,
		State:        datapb.CopySegmentTaskState_CopySegmentTaskFailed,
		NodeId:       10,
	})
	require.NoError(t, copyMeta.AddTask(ctx, failedTask))

	cluster := &stubCopyCluster{}
	inspector := NewCopySegmentInspector(ctx, m, copyMeta, nil, cluster).(*Inspector)
	inspector.inspect()
	inspector.runCleanupOnce(ctx)

	require.Zero(t, cluster.dropCalls, "Inspector must leave CreatesCollection=true task worker drop to the scheduler")
	require.Equal(t, int64(10), copyMeta.GetTask(ctx, 9101).GetNodeId())
}

func TestInspectorInspectKeepsLegacyClassificationAcrossConcurrentJobGC(t *testing.T) {
	ctx, m, copyMeta, _ := newLegacyUpgradeTestEnv(t)
	require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 103, CollectionID: 200, PartitionID: -1, InsertChannel: "ch1",
		Level: datapb.SegmentLevel_L0, State: commonpb.SegmentState_Flushed, IsImporting: false,
	})))
	job := &Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:             911,
			CollectionId:      200,
			State:             datapb.CopySegmentJobState_CopySegmentJobFailed,
			CreatesCollection: false,
		},
		Tr: timerecord.NewTimeRecorder("legacy-concurrent-gc"),
	}
	require.NoError(t, copyMeta.AddJob(ctx, job))

	failedTask := &Task{Ctx: ctx, CopyMeta: copyMeta, Meta: m, Tr: timerecord.NewTimeRecorder("t-legacy-gc"), Times: taskcommon.NewTimes()}
	failedTask.Task.Store(&datapb.CopySegmentTask{
		TaskId:       9111,
		JobId:        911,
		CollectionId: 200,
		State:        datapb.CopySegmentTaskState_CopySegmentTaskFailed,
		NodeId:       10,
		IdMappings:   []*datapb.CopySegmentIDMapping{{SourceSegmentId: 3, TargetSegmentId: 103, PartitionId: -1}},
	})
	require.NoError(t, copyMeta.AddTask(ctx, failedTask))

	var origGetTasks func(*Meta, context.Context, int64) []CopySegmentTask
	patch := mockey.Mock((*Meta).GetTasksByJobID).Origin(&origGetTasks).To(
		func(cm *Meta, c context.Context, jobID int64) []CopySegmentTask {
			tasks := origGetTasks(cm, c, jobID)
			if jobID == 911 {
				require.NoError(t, cm.RemoveJob(c, jobID))
			}
			return tasks
		}).Build()
	defer patch.UnPatch()

	cluster := &stubCopyCluster{}
	inspector := NewCopySegmentInspector(ctx, m, copyMeta, nil, cluster).(*Inspector)
	inspector.inspect()

	require.Equal(t, commonpb.SegmentState_Flushed, m.GetSegment(ctx, 103).GetState(), "legacy task must not fall through to normal segment drop if job is concurrently GC'd")
}

type legacyDispatchScheduler struct {
	*CleanupEnqueueRecorder
}

func (*legacyDispatchScheduler) AbortAndRemoveTask(int64) {}

func TestLegacyWorkerReleaseInCleanupDoesNotBlockMasterDispatch(t *testing.T) {
	ctx, m, copyMeta, _ := newLegacyUpgradeTestEnv(t)
	legacyJob := &Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:             912,
			CollectionId:      200,
			State:             datapb.CopySegmentJobState_CopySegmentJobFailed,
			CreatesCollection: false,
		},
		Tr: timerecord.NewTimeRecorder("legacy-slow-drop"),
	}
	require.NoError(t, copyMeta.AddJob(ctx, legacyJob))
	legacyTask := &Task{Ctx: ctx, CopyMeta: copyMeta, Meta: m, Tr: timerecord.NewTimeRecorder("t-legacy"), Times: taskcommon.NewTimes()}
	legacyTask.Task.Store(&datapb.CopySegmentTask{
		TaskId:       9121,
		JobId:        912,
		CollectionId: 200,
		State:        datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
		NodeId:       10,
	})
	require.NoError(t, copyMeta.AddTask(ctx, legacyTask))

	masterJob := &Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:             913,
			CollectionId:      201,
			State:             datapb.CopySegmentJobState_CopySegmentJobExecuting,
			CreatesCollection: true,
		},
		Tr: timerecord.NewTimeRecorder("master-pending"),
	}
	require.NoError(t, copyMeta.AddJob(ctx, masterJob))
	pendingTask := &Task{Ctx: ctx, CopyMeta: copyMeta, Meta: m, Tr: timerecord.NewTimeRecorder("t-master"), Times: taskcommon.NewTimes()}
	pendingTask.Task.Store(&datapb.CopySegmentTask{
		TaskId:       9131,
		JobId:        913,
		CollectionId: 201,
		State:        datapb.CopySegmentTaskState_CopySegmentTaskPending,
		NodeId:       meta.NullNodeID,
	})
	require.NoError(t, copyMeta.AddTask(ctx, pendingTask))

	enteredDrop := make(chan struct{})
	releaseDrop := make(chan struct{})
	var enterOnce sync.Once
	cluster := &stubCopyCluster{
		dropFn: func(_ int64, _ int64) error {
			enterOnce.Do(func() { close(enteredDrop) })
			<-releaseDrop
			return nil
		},
	}

	scheduler := &legacyDispatchScheduler{
		CleanupEnqueueRecorder: &CleanupEnqueueRecorder{Enqueued: make(chan int64, 1)},
	}
	oldInterval := Params.DataCoordCfg.CopySegmentCheckInterval.SwapTempValue("0.01")
	defer Params.DataCoordCfg.CopySegmentCheckInterval.SwapTempValue(oldInterval)

	inspector := NewCopySegmentInspector(ctx, m, copyMeta, scheduler, cluster).(*Inspector)
	done := make(chan struct{})
	go func() {
		defer close(done)
		inspector.Start()
	}()
	defer func() {
		inspector.Close()
		select {
		case <-releaseDrop:
		default:
			close(releaseDrop)
		}
		<-done
	}()

	select {
	case <-enteredDrop:
	case <-time.After(5 * time.Second):
		t.Fatal("cleanup worker did not start dropping legacy worker task")
	}

	select {
	case enqueuedID := <-scheduler.Enqueued:
		require.Equal(t, int64(9131), enqueuedID)
	case <-time.After(5 * time.Second):
		t.Fatal("slow legacy DropCopySegment RPC blocked master task dispatch")
	}

	close(releaseDrop)
	require.Eventually(t, func() bool {
		return copyMeta.GetTask(ctx, 9121).GetNodeId() == meta.NullNodeID
	}, 5*time.Second, 10*time.Millisecond)
}
