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
	"fmt"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/server/v3/embed"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	ctask "github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	"github.com/milvus-io/milvus/internal/metastore"
	kvdatacoord "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	etcdutil "github.com/milvus-io/milvus/pkg/v3/util/etcd"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

type copyGroupingMetaTarget struct{ CopySegmentMeta }

type failingSecondMultiSaveKV struct {
	kv.MetaKv
	writes int
}

type stubL0WorkerCluster struct {
	session.Cluster
	result *datapb.CompactionPlanResult
}

func (k *failingSecondMultiSaveKV) MultiSave(ctx context.Context, kvs map[string]string) error {
	k.writes++
	if k.writes == 2 {
		return merr.ErrServiceUnavailable
	}
	return k.MetaKv.MultiSave(ctx, kvs)
}

func (w stubL0WorkerCluster) QueryCompaction(int64, *datapb.CompactionStateRequest) (*datapb.CompactionPlanResult, error) {
	return w.result, nil
}

func TestCopySegmentChecker_TextUsesConfiguredGrouping(t *testing.T) {
	cfg := &Params.DataCoordCfg.MaxSegmentsPerCopyTask
	previous := cfg.GetValue()
	defer cfg.SwapTempValue(previous)
	for _, size := range []int{1000, 0, -1} {
		for _, text := range []bool{false, true} {
			t.Run(fmt.Sprintf("size=%d/text=%t", size, text), func(t *testing.T) {
				cfg.SwapTempValue(fmt.Sprint(size))
				slotKey := Params.DataCoordCfg.SnapshotTaskSlotUsage.Key
				Params.Save(slotKey, "16")
				defer Params.Reset(slotKey)
				ctx := context.Background()
				pb := &datapb.CopySegmentJob{JobId: 1, State: datapb.CopySegmentJobState_CopySegmentJobPending}
				if text {
					// Older persisted jobs must also use configured grouping for new tasks.
					pb.Options = []*commonpb.KeyValuePair{{Key: "snapshot_has_text", Value: "true"}}
				}
				for id := int64(1); id <= 2001; id++ {
					pb.IdMappings = append(pb.IdMappings, &datapb.CopySegmentIDMapping{SourceSegmentId: id})
				}
				job := &Job{CopySegmentJob: pb}
				fake := &copyGroupingMetaTarget{}
				defer mockey.Mock((*copyGroupingMetaTarget).GetJob).Return(job).Build().UnPatch()
				var tasks []CopySegmentTask
				defer mockey.Mock((*copyGroupingMetaTarget).GetTasksByJobID).To(func(context.Context, int64) []CopySegmentTask { return tasks }).Build().UnPatch()
				defer mockey.Mock((*copyGroupingMetaTarget).AddTask).To(func(_ context.Context, task CopySegmentTask) error { tasks = append(tasks, task); return nil }).Build().UnPatch()
				// Simulate a failed state transition after durable task creation.
				defer mockey.Mock((*copyGroupingMetaTarget).UpdateJobInState).Return(false, errors.New("persist failed")).Build().UnPatch()
				var next int64
				defer mockey.Mock((*EmbeddedAllocator).AllocID).To(func(context.Context) (int64, error) { next++; return next, nil }).Build().UnPatch()
				checker := &Checker{ctx: ctx, copyMeta: fake, alloc: &EmbeddedAllocator{}}
				require.NotPanics(t, func() { checker.CheckPendingJob(job) })
				if size <= 0 {
					require.Empty(t, tasks, "invalid configuration must not create tasks")
					require.Zero(t, next, "invalid configuration must not allocate IDs")
					require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobPending, job.GetState())
					// Fixing the configuration resumes the same job's pending mappings.
					cfg.SwapTempValue("1000")
					checker.CheckPendingJob(job)
				}
				require.Len(t, tasks, 3)
				require.Len(t, tasks[0].GetIdMappings(), 1000)
				require.Len(t, tasks[1].GetIdMappings(), 1000)
				require.Len(t, tasks[2].GetIdMappings(), 1)
				var count int
				for _, task := range tasks {
					count += len(task.GetIdMappings())
					require.EqualValues(t, 16, task.GetTaskSlot())
				}
				require.Equal(t, 2001, count)
				before := len(tasks)
				Params.Save(slotKey, "32")
				checker.CheckPendingJob(job)
				require.Len(t, tasks, before, "recovery must reuse the persisted task grouping")
				for _, task := range tasks {
					require.EqualValues(t, 16, task.GetTaskSlot())
				}
			})
		}
	}
}

type gcPinSnapshotSource struct{ SnapshotSource }

func (*gcPinSnapshotSource) UnpinSnapshot(context.Context, int64) (int64, string, int, error) {
	panic("UnpinSnapshot must be patched")
}

func (*gcPinSnapshotSource) IsPinActive(int64) bool {
	panic("IsPinActive must be patched")
}

func TestCheckGC_UnpinsTerminalJob(t *testing.T) {
	ctx := context.Background()
	catalog := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "", "")
	jobs, err := NewCopySegmentMeta(ctx, catalog, nil, nil, nil, nil)
	require.NoError(t, err)
	checker := NewCopySegmentChecker(ctx, nil, nil, nil, jobs).(*Checker)
	checker.SnapshotSource = &gcPinSnapshotSource{}

	const jobID = int64(1001)
	job := &Job{CopySegmentJob: &datapb.CopySegmentJob{JobId: jobID, PinId: 88}}
	UpdateCopyJobState(datapb.CopySegmentJobState_CopySegmentJobCompleted)(job)
	require.NoError(t, jobs.AddJob(ctx, job))

	unpin := mockey.Mock((*gcPinSnapshotSource).UnpinSnapshot).When(
		func(_ *gcPinSnapshotSource, _ context.Context, pinID int64) bool { return pinID == job.GetPinId() },
	).Return(int64(10), "snap_gc", 0, nil).Build()
	defer unpin.UnPatch()

	retention := Params.DataCoordCfg.CopySegmentTaskRetention.GetAsDuration(time.Second)
	before := time.Now().Truncate(time.Millisecond)
	checker.CheckGC(job)
	updated := jobs.GetJob(ctx, jobID)
	require.NotNil(t, updated)
	require.WithinRange(t, tsoutil.PhysicalTime(updated.GetCleanupTs()), before.Add(retention), time.Now().Add(retention))
	require.Less(t, updated.GetCleanupTs(), job.GetCleanupTs())

	saveJob := mockey.Mock((*kvdatacoord.Catalog).SaveCopySegmentJob).Return(nil).Build()
	defer saveJob.UnPatch()
	unpin.Return(int64(0), "", 0, nil)
	checker.CheckGC(updated)
	require.Equal(t, updated.GetCleanupTs(), jobs.GetJob(ctx, jobID).GetCleanupTs())
	require.Zero(t, saveJob.Times(), "subsequent ticks with already-released pin must not rewrite job")
}

func TestCheckGC_NospaceDeletesExpiredJobWithoutSavingIt(t *testing.T) {
	ctx := context.Background()
	const jobID = int64(1002)
	catalog := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "", "")
	require.NoError(t, catalog.SaveCopySegmentJob(ctx, &datapb.CopySegmentJob{
		JobId:     jobID,
		PinId:     89,
		State:     datapb.CopySegmentJobState_CopySegmentJobCompleted,
		CleanupTs: tsoutil.ComposeTSByTime(time.Now().Add(-time.Hour)),
	}))
	require.NoError(t, catalog.SaveCopySegmentTask(ctx, &datapb.CopySegmentTask{
		TaskId: 2001,
		JobId:  jobID,
		NodeId: meta.NullNodeID,
		State:  datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
	}))

	nospace := errors.New("etcdserver: mvcc: database space exceeded")
	unpin := mockey.Mock((*gcPinSnapshotSource).UnpinSnapshot).Return(int64(0), "", 0, nospace).Build()
	defer unpin.UnPatch()
	saveJob := mockey.Mock((*kvdatacoord.Catalog).SaveCopySegmentJob).Return(nospace).Build()
	defer saveJob.UnPatch()
	active := mockey.Mock((*gcPinSnapshotSource).IsPinActive).Return(true).Build()
	defer active.UnPatch()

	// Each tick uses a fresh checker and reloads the same catalog, as after a restart.
	check := func() {
		jobs, err := NewCopySegmentMeta(ctx, catalog, nil, nil, nil, nil)
		require.NoError(t, err)
		checker := NewCopySegmentChecker(ctx, nil, nil, nil, jobs).(*Checker)
		checker.SnapshotSource = &gcPinSnapshotSource{}
		job := jobs.GetJob(ctx, jobID)
		require.NotNil(t, job)
		checker.CheckGC(job)
	}
	check()
	persistedJobs, err := catalog.ListCopySegmentJobs(ctx)
	require.NoError(t, err)
	require.Len(t, persistedJobs, 1)
	persistedTasks, err := catalog.ListCopySegmentTasks(ctx)
	require.NoError(t, err)
	require.Len(t, persistedTasks, 1)

	active.Return(false)
	check()
	persistedJobs, err = catalog.ListCopySegmentJobs(ctx)
	require.NoError(t, err)
	require.Empty(t, persistedJobs)
	persistedTasks, err = catalog.ListCopySegmentTasks(ctx)
	require.NoError(t, err)
	require.Empty(t, persistedTasks)
	require.Equal(t, 2, unpin.Times())
	require.Zero(t, saveJob.Times(), "GC must make progress using only DELETEs")
}

func TestCheckGC_RefreshesElapsedCleanupTsAfterDelayedUnpin(t *testing.T) {
	for _, tc := range []struct {
		name    string
		jobID   int64
		saveErr error
	}{
		{name: "deadline persisted", jobID: 100},
		{name: "deadline write fails", jobID: 101, saveErr: errors.New("transient catalog error")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			catalog := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "", "")
			jobs, err := NewCopySegmentMeta(ctx, catalog, nil, nil, nil, nil)
			require.NoError(t, err)
			checker := NewCopySegmentChecker(ctx, nil, nil, nil, jobs).(*Checker)
			checker.SnapshotSource = &gcPinSnapshotSource{}

			unpin := mockey.Mock((*gcPinSnapshotSource).UnpinSnapshot).
				Return(int64(0), "", 0, errors.New("transient etcd error")).Build()
			defer unpin.UnPatch()
			active := mockey.Mock((*gcPinSnapshotSource).IsPinActive).Return(true).Build()
			defer active.UnPatch()

			job := &Job{CopySegmentJob: &datapb.CopySegmentJob{
				JobId:     tc.jobID,
				PinId:     90,
				State:     datapb.CopySegmentJobState_CopySegmentJobCompleted,
				CleanupTs: tsoutil.ComposeTSByTime(time.Now().Add(-time.Hour)),
			}}
			require.NoError(t, jobs.AddJob(ctx, job))
			checker.CheckGC(job)
			require.Equal(t, job.GetCleanupTs(), jobs.GetJob(ctx, tc.jobID).GetCleanupTs())

			unpin.Return(int64(10), "snap_delayed", 0, nil)
			var failSave *mockey.Mocker
			if tc.saveErr != nil {
				failSave = mockey.Mock((*kvdatacoord.Catalog).SaveCopySegmentJob).Return(tc.saveErr).Build()
				defer failSave.UnPatch()
			}
			before := time.Now().Truncate(time.Millisecond)
			checker.CheckGC(job)
			updated := jobs.GetJob(ctx, tc.jobID)
			require.NotNil(t, updated, "never delete the job in the tick that released the pin")
			if tc.saveErr != nil {
				require.Equal(t, 1, failSave.Times())
				require.Equal(t, job.GetCleanupTs(), updated.GetCleanupTs())
				return
			}
			retention := Params.DataCoordCfg.CopySegmentTaskRetention.GetAsDuration(time.Second)
			require.WithinRange(t, tsoutil.PhysicalTime(updated.GetCleanupTs()), before.Add(retention), time.Now().Add(retention))
		})
	}
}

// Each target belongs to a separate task, as when the L0 copy finishes first.
func newRestorePublicationTest(t *testing.T, levels ...datapb.SegmentLevel) (*Checker, *Job, []*Task) {
	t.Helper()
	ctx := t.Context()
	catalog := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "", "")
	mt := &meta.Meta{Ctx: ctx, Catalog: catalog, Segments: meta.NewSegmentsInfo()}
	copies, err := NewCopySegmentMeta(ctx, catalog, mt, nil, nil, nil)
	require.NoError(t, err)
	job := newTestCopyJob(100, datapb.CopySegmentJobState_CopySegmentJobExecuting).(*Job)
	job.TimeoutTs = CopyJobTimeoutTs(time.Hour)
	var tasks []*Task
	for i, level := range levels {
		id := int64(i + 1)
		seg := newTestCopySegment(id)
		seg.Level = level
		require.NoError(t, mt.AddSegment(ctx, seg))
		task := CreateTestCopyTask(job.GetCollectionId(), id).(*Task)
		task.Task.Load().TaskId = id + 1000
		task.Task.Load().NodeId = meta.NullNodeID
		task.GetIdMappings()[0].SourceSegmentId = id
		job.IdMappings = append(job.IdMappings, task.GetIdMappings()...)
		require.NoError(t, copies.AddTask(ctx, task))
		tasks = append(tasks, task)
	}
	require.NoError(t, copies.AddJob(ctx, job))
	return &Checker{ctx: ctx, meta: mt, copyMeta: copies}, job, tasks
}

func TestCopySegmentPublicationAfterLastTask(t *testing.T) {
	ctx := t.Context()
	c, job, tasks := newRestorePublicationTest(t, datapb.SegmentLevel_L0, datapb.SegmentLevel_L1)
	indexCh := make(chan int64, 2)
	defer mockey.Mock(meta.GetBuildIndexChSingleton).Return(indexCh).Build().UnPatch()
	for i, task := range tasks {
		id := task.GetIdMappings()[0].GetTargetSegmentId()
		resp := &datapb.QueryCopySegmentResponse{
			State:          datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
			SegmentResults: []*datapb.CopySegmentResult{{SegmentId: id}},
		}
		require.NoError(t, SyncCopySegmentTask(task, resp, c.copyMeta, c.meta, nil))
		if i == 0 {
			c.CheckCopyingJob(job)
			require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobExecuting, c.copyMeta.GetJob(ctx, job.GetJobId()).GetState())
		}
		require.Empty(t, c.meta.GetCompactableSegmentGroupByCollection()[job.GetCollectionId()])
	}
	c.CheckCopyingJob(job)
	require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobCompleted, c.copyMeta.GetJob(ctx, job.GetJobId()).GetState())
	// A stale snapshot from the same checker tick must not overwrite the Completed job.
	expired := job.Clone().(*Job)
	expired.TimeoutTs = CopyJobTimeoutTs(-time.Minute)
	c.TryTimeoutJob(expired)
	require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobCompleted, c.copyMeta.GetJob(ctx, job.GetJobId()).GetState())
	segments, err := c.meta.Catalog.ListSegments(ctx, job.GetCollectionId())
	require.NoError(t, err)
	require.Len(t, segments, 2)
	for _, segment := range segments {
		require.Equal(t, commonpb.SegmentState_Flushed, segment.GetState())
		require.False(t, segment.GetIsImporting())
	}
	require.Len(t, c.meta.GetCompactableSegmentGroupByCollection()[job.GetCollectionId()], 1)
	require.Len(t, indexCh, 1)
	require.EqualValues(t, 2, <-indexCh)
}

func TestCopySegmentPublicationOrderAndRetry(t *testing.T) {
	for _, tc := range []struct {
		name     string
		limit    string
		failAt   int
		attempts [][]int64
	}{
		{"non-L0 before L0", "2", 0, [][]int64{{2}, {1}}},
		{"retry data before deletes", "1", 1, [][]int64{{2}, {2}, {1}}},
		{"retry only deletes", "1", 2, [][]int64{{2}, {1}, {1}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			cfg := &Params.MetaStoreCfg.MaxEtcdTxnNum
			defer cfg.SwapTempValue(cfg.SwapTempValue(tc.limit))
			c, job, tasks := newRestorePublicationTest(t, datapb.SegmentLevel_L0, datapb.SegmentLevel_L1)
			for _, task := range tasks {
				require.NoError(t, c.copyMeta.UpdateTask(ctx, task.GetTaskId(), UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskCompleted)))
			}

			var attempts [][]int64
			var persist func(*kvdatacoord.Catalog, context.Context, []*datapb.SegmentInfo, ...metastore.BinlogsIncrement) error
			defer mockey.Mock((*kvdatacoord.Catalog).AlterSegments).Origin(&persist).To(func(catalog *kvdatacoord.Catalog, ctx context.Context, segments []*datapb.SegmentInfo, updates ...metastore.BinlogsIncrement) error {
				var ids []int64
				for _, segment := range segments {
					ids = append(ids, segment.GetID())
				}
				slices.Sort(ids)
				attempts = append(attempts, ids)
				if len(attempts) == tc.failAt {
					return merr.ErrServiceUnavailable
				}
				return persist(catalog, ctx, segments, updates...)
			}).Build().UnPatch()

			c.CheckCopyingJob(job)
			if tc.failAt > 0 {
				require.Len(t, attempts, tc.failAt)
				require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobExecuting, c.copyMeta.GetJob(ctx, 100).GetState())
				require.True(t, c.meta.GetSegment(ctx, 1).GetIsImporting())
				// Resume from the catalog as a fresh DataCoord would.
				segments, err := c.meta.Catalog.ListSegments(ctx, job.GetCollectionId())
				require.NoError(t, err)
				require.Len(t, segments, 2)
				reloaded := &meta.Meta{Ctx: ctx, Catalog: c.meta.Catalog, Segments: meta.NewSegmentsInfo()}
				for _, segment := range segments {
					require.Equal(t, tc.failAt == 1 || segment.GetID() == 1, segment.GetIsImporting())
					reloaded.Segments.SetSegment(segment.GetID(), meta.NewSegmentInfo(segment))
				}
				c.meta = reloaded
				c.copyMeta, err = NewCopySegmentMeta(ctx, reloaded.Catalog, reloaded, nil, nil, nil)
				require.NoError(t, err)
				c.CheckCopyingJob(c.copyMeta.GetJob(ctx, job.GetJobId()))
			}
			require.Equal(t, tc.attempts, attempts)
			require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobCompleted, c.copyMeta.GetJob(ctx, 100).GetState())
		})
	}
}

func TestCopySegmentPublicationRechecksDroppedTarget(t *testing.T) {
	ctx := t.Context()
	c, job, tasks := newRestorePublicationTest(t, datapb.SegmentLevel_L1)
	require.NoError(t, c.copyMeta.UpdateTask(ctx, tasks[0].GetTaskId(), UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskCompleted)))
	indexCh := make(chan int64, 1)
	defer mockey.Mock(meta.GetBuildIndexChSingleton).Return(indexCh).Build().UnPatch()
	// Force DropVirtualChannel's mutation between the level lookup and publication.
	var lookup func(*meta.Meta, context.Context, int64) *meta.SegmentInfo
	patch := mockey.Mock((*meta.Meta).GetSegment).Origin(&lookup).To(func(mt *meta.Meta, ctx context.Context, id int64) *meta.SegmentInfo {
		old := lookup(mt, ctx, id)
		require.NoError(t, mt.UpdateDropChannelSegmentInfo(ctx, old.GetInsertChannel(), nil))
		return old
	}).Build()
	defer patch.UnPatch()
	c.FinishJob(job, 100)
	current := c.copyMeta.GetJob(ctx, 100)
	require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobFailed, current.GetState())
	require.Contains(t, current.GetReason(), merr.ErrDataIntegrity.Error())
	target := c.meta.Segments.GetSegment(1)
	require.Equal(t, commonpb.SegmentState_Dropped, target.GetState())
	require.True(t, target.GetIsImporting())
	require.Empty(t, indexCh)
}

func TestCopySegmentPublicationMissingTarget(t *testing.T) {
	ctx := t.Context()
	c, job, tasks := newRestorePublicationTest(t, datapb.SegmentLevel_L1)
	require.NoError(t, c.copyMeta.UpdateTask(ctx, tasks[0].GetTaskId(), UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskCompleted)))
	require.NoError(t, c.meta.DropSegment(ctx, 1))
	// A failed terminal-state write must leave the checker able to report the
	// same missing target on the next tick.
	func() {
		defer mockey.Mock((*kvdatacoord.Catalog).SaveCopySegmentJob).Return(merr.ErrServiceUnavailable).Build().UnPatch()
		c.FinishJob(job, 0)
		require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobExecuting, c.copyMeta.GetJob(ctx, 100).GetState())
	}()
	c.FinishJob(job, 0)
	current := c.copyMeta.GetJob(ctx, 100)
	require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobFailed, current.GetState())
	require.Contains(t, current.GetReason(), merr.ErrSegmentNotFound.Error())
}

func TestRestorePublicationSkipsPreviouslyPublishedTargets(t *testing.T) {
	ctx := t.Context()
	c, job, tasks := newRestorePublicationTest(t, datapb.SegmentLevel_L1, datapb.SegmentLevel_L0)
	for _, task := range tasks {
		require.NoError(t, c.copyMeta.UpdateTask(ctx, task.GetTaskId(), UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskCompleted)))
	}
	require.NoError(t, c.meta.UpdateSegmentsInfo(ctx, meta.UpdateStatusOperator(1, commonpb.SegmentState_Flushed), meta.UpdateIsImporting(1, false),
		meta.UpdateStatusOperator(2, commonpb.SegmentState_Dropped), meta.UpdateIsImporting(2, false)))
	// Both records are already published. Any attempted catalog write would fail the test.
	defer mockey.Mock((*kvdatacoord.Catalog).AlterSegments).Return(merr.ErrServiceUnavailable).Build().UnPatch()
	c.FinishJob(job, 100)
	require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobCompleted, c.copyMeta.GetJob(ctx, 100).GetState())
	require.Equal(t, commonpb.SegmentState_Dropped, c.meta.GetSegment(ctx, 2).GetState())
}

func TestRestoreFailureCleansAllTargets(t *testing.T) {
	ctx := t.Context()
	c, job, tasks := newRestorePublicationTest(t, datapb.SegmentLevel_L1, datapb.SegmentLevel_L0)
	// Simulate segment 1 already published in an earlier attempt while segment 2 is still Importing.
	require.NoError(t, c.meta.UpdateSegmentsInfo(ctx, meta.UpdateStatusOperator(1, commonpb.SegmentState_Flushed), meta.UpdateIsImporting(1, false)))
	require.NoError(t, c.copyMeta.UpdateTask(ctx, tasks[1].GetTaskId(), UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskCompleted)))
	expiredJob := job.Clone().(*Job)
	expiredJob.TimeoutTs = CopyJobTimeoutTs(-time.Minute)
	c.TryTimeoutJob(expiredJob)
	failed := c.copyMeta.GetJob(ctx, 100)
	require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobFailed, failed.GetState())
	c.CheckFailedJob(failed)
	inspector := &Inspector{ctx: ctx, meta: c.meta}
	for _, task := range tasks {
		require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskFailed, task.GetState())
	}

	// CheckGC waits while any target segment (published or unpublished) is still non-Dropped.
	expired := failed.Clone().(*Job)
	expired.CleanupTs = CopyJobTimeoutTs(-time.Minute)
	c.CheckGC(expired)
	require.NotNil(t, c.copyMeta.GetJob(ctx, 100))

	inspector.ProcessFailed(tasks[0])
	seg1 := c.meta.GetSegment(ctx, 1)
	require.Equal(t, commonpb.SegmentState_Dropped, seg1.GetState())
	require.NotZero(t, seg1.GetDroppedAt())

	// Still blocked until task 1's target segment is also Dropped.
	c.CheckGC(expired)
	require.NotNil(t, c.copyMeta.GetJob(ctx, 100))
	require.NotNil(t, c.copyMeta.GetTask(ctx, tasks[1].GetTaskId()))

	inspector.ProcessFailed(tasks[1])
	seg2 := c.meta.GetSegment(ctx, 2)
	require.Equal(t, commonpb.SegmentState_Dropped, seg2.GetState())
	require.NotZero(t, seg2.GetDroppedAt())

	c.CheckGC(expired)
	require.Nil(t, c.copyMeta.GetJob(ctx, 100))
	require.Empty(t, c.copyMeta.GetTasksByJobID(ctx, 100))
}

func TestRestoreTimeoutWhenTasksCoverOnlyPartOfJob(t *testing.T) {
	ctx := t.Context()
	c, job, tasks := newRestorePublicationTest(t, datapb.SegmentLevel_L1, datapb.SegmentLevel_L0)
	require.NoError(t, c.copyMeta.RemoveTask(ctx, tasks[1].GetTaskId()))
	require.NoError(t, c.copyMeta.UpdateTask(ctx, tasks[0].GetTaskId(), UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskCompleted)))
	c.CheckCopyingJob(job)
	require.True(t, c.meta.GetSegment(ctx, 1).GetIsImporting())
	expired := job.Clone().(*Job)
	expired.TimeoutTs = CopyJobTimeoutTs(-time.Minute)
	c.TryTimeoutJob(expired)
	require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobFailed, c.copyMeta.GetJob(ctx, 100).GetState())
}

func TestCopySegmentPublicationOrderSurvivesTxnLimitChange(t *testing.T) {
	ctx := t.Context()
	cfg := &Params.MetaStoreCfg.MaxEtcdTxnNum
	defer cfg.SwapTempValue(cfg.GetValue())
	cfg.SwapTempValue("6")

	c, job, tasks := newRestorePublicationTest(t,
		datapb.SegmentLevel_L0, datapb.SegmentLevel_L0, datapb.SegmentLevel_L0,
		datapb.SegmentLevel_L1, datapb.SegmentLevel_L1, datapb.SegmentLevel_L1)
	for _, task := range tasks {
		require.NoError(t, c.copyMeta.UpdateTask(ctx, task.GetTaskId(), UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskCompleted)))
	}

	catalog := c.meta.Catalog.(*kvdatacoord.Catalog)
	catalog.MetaKv = &failingSecondMultiSaveKV{MetaKv: catalog.MetaKv}
	cfg.SwapTempValue("2")

	c.FinishJob(job, 0)
	segments, err := catalog.ListSegments(ctx, 100)
	require.NoError(t, err)
	for _, seg := range segments {
		if seg.GetLevel() == datapb.SegmentLevel_L0 {
			require.Equal(t, commonpb.SegmentState_Importing, seg.GetState())
			require.True(t, seg.GetIsImporting())
		}
	}
}

func TestCopySegmentPublicationPerSegmentAvoidsEtcdSizeLimit(t *testing.T) {
	cfg := embed.NewConfig()
	cfg.Dir = t.TempDir()
	cfg.LogLevel = "error"
	cfg.ListenClientUrls = []url.URL{{Scheme: "http", Host: "127.0.0.1:0"}}
	cfg.ListenPeerUrls = []url.URL{{Scheme: "http", Host: "127.0.0.1:0"}}
	cfg.AdvertiseClientUrls = cfg.ListenClientUrls
	cfg.AdvertisePeerUrls = cfg.ListenPeerUrls
	cfg.InitialCluster = cfg.InitialClusterFromName(cfg.Name)
	server, err := embed.StartEtcd(cfg)
	require.NoError(t, err)
	defer server.Close()
	select {
	case <-server.Server.ReadyNotify():
	case <-time.After(10 * time.Second):
		t.Fatal("etcd startup timeout")
	}

	client, err := etcdutil.GetRemoteEtcdClient([]string{server.Clients[0].Addr().String()})
	require.NoError(t, err)
	defer client.Close()

	ctx := t.Context()
	// 4 segments x ~600 KiB = ~2.4 MiB total (> etcd/client/v3 defaultMaxCallSendMsgSize 2 MiB),
	// while each individual segment fits cleanly in etcd.
	c, job, tasks := newRestorePublicationTest(t,
		datapb.SegmentLevel_L1, datapb.SegmentLevel_L1,
		datapb.SegmentLevel_L1, datapb.SegmentLevel_L0)
	c.meta.Catalog.(*kvdatacoord.Catalog).MetaKv = etcdkv.NewEtcdKV(client, "copyseg-size-test")
	largePayload := strings.Repeat("x", 600*1024)
	for i, task := range tasks {
		id := int64(i + 1)
		require.NoError(t, c.meta.UpdateSegmentsInfo(ctx, func(pack *meta.UpdateSegmentPack) bool {
			pack.Get(id).ManifestPath = largePayload
			return true
		}))
		require.NoError(t, c.copyMeta.UpdateTask(ctx, task.GetTaskId(), UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskCompleted)))
	}

	c.CheckCopyingJob(job)
	require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobCompleted, c.copyMeta.GetJob(ctx, 100).GetState())
	for id := int64(1); id <= 4; id++ {
		seg := c.meta.GetSegment(ctx, id)
		require.Equal(t, commonpb.SegmentState_Flushed, seg.GetState())
		require.False(t, seg.GetIsImporting())
	}
}

func TestCopySegmentPublicationFailureRetiresAllTargets(t *testing.T) {
	retireFailedJob := func(t *testing.T, c *Checker, jobID int64) {
		t.Helper()
		failed := c.copyMeta.GetJob(t.Context(), jobID)
		require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobFailed, failed.GetState())
		c.CheckFailedJob(failed)
		(&Inspector{ctx: t.Context(), meta: c.meta, copyMeta: c.copyMeta}).Inspect()
	}

	t.Run("preexisting_dropped_importing_l0", func(t *testing.T) {
		ctx := t.Context()
		c, job, tasks := newRestorePublicationTest(t, datapb.SegmentLevel_L0, datapb.SegmentLevel_L1)
		for _, task := range tasks {
			require.NoError(t, c.copyMeta.UpdateTask(ctx, task.GetTaskId(), UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskCompleted)))
		}
		require.NoError(t, c.meta.UpdateSegmentsInfo(ctx, func(pack *meta.UpdateSegmentPack) bool {
			seg := pack.Get(1)
			meta.UpdateSegStateAndPrepareMetrics(seg, commonpb.SegmentState_Dropped, pack.MetricMutation)
			return true
		}))
		c.FinishJob(job, 200)
		require.Contains(t, c.copyMeta.GetJob(ctx, 100).GetReason(), merr.ErrDataIntegrity.Error())
		// Pre-validation aborts before Phase 1 exposes L1.
		require.Equal(t, commonpb.SegmentState_Importing, c.meta.GetSegment(ctx, 2).GetState())

		retireFailedJob(t, c, 100)
		require.Equal(t, commonpb.SegmentState_Dropped, c.meta.GetSegment(ctx, 2).GetState())
	})

	t.Run("retry_after_phase1_and_restart_with_dropped_l0", func(t *testing.T) {
		ctx := t.Context()
		c, job, tasks := newRestorePublicationTest(t, datapb.SegmentLevel_L0, datapb.SegmentLevel_L1, datapb.SegmentLevel_L0)
		require.NoError(t, c.meta.UpdateSegmentsInfo(ctx, func(pack *meta.UpdateSegmentPack) bool {
			pack.Get(1).InsertChannel = "retired-channel"
			return true
		}))
		for _, task := range tasks {
			require.NoError(t, c.copyMeta.UpdateTask(ctx, task.GetTaskId(), UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskCompleted)))
		}
		catalog := c.meta.Catalog.(*kvdatacoord.Catalog)
		catalog.MetaKv = &failingSecondMultiSaveKV{MetaKv: catalog.MetaKv}
		// Write 1 publishes L1 (id=2); write 2 fails transiently on L0 (id=1).
		c.FinishJob(job, 100)
		require.Equal(t, commonpb.SegmentState_Flushed, c.meta.GetSegment(ctx, 2).GetState())
		require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobExecuting, c.copyMeta.GetJob(ctx, 100).GetState())

		// External drop retires L0 (id=1) while still importing, then DataCoord restarts.
		require.NoError(t, c.meta.UpdateDropChannelSegmentInfo(ctx, "retired-channel", nil))
		stored, err := catalog.ListSegments(ctx, 100)
		require.NoError(t, err)
		c.meta = &meta.Meta{Ctx: ctx, Catalog: catalog, Segments: meta.NewSegmentsInfo()}
		for _, seg := range stored {
			c.meta.Segments.SetSegment(seg.GetID(), meta.NewSegmentInfo(seg))
		}
		c.copyMeta, err = NewCopySegmentMeta(ctx, catalog, c.meta, nil, nil, nil)
		require.NoError(t, err)

		c.CheckCopyingJob(c.copyMeta.GetJob(ctx, 100))
		retireFailedJob(t, c, 100)
		for id := int64(1); id <= 3; id++ {
			require.Equal(t, commonpb.SegmentState_Dropped, c.meta.GetSegment(ctx, id).GetState(), "segment %d must be retired", id)
		}
	})

	t.Run("phase2_partial_l0_failure_retires_published_l0_and_l1", func(t *testing.T) {
		ctx := t.Context()
		c, job, tasks := newRestorePublicationTest(t, datapb.SegmentLevel_L0, datapb.SegmentLevel_L0, datapb.SegmentLevel_L1)
		require.NoError(t, c.meta.UpdateSegmentsInfo(ctx, func(pack *meta.UpdateSegmentPack) bool {
			pack.Get(2).InsertChannel = "ch_l0_drop"
			return true
		}))
		for _, task := range tasks {
			require.NoError(t, c.copyMeta.UpdateTask(ctx, task.GetTaskId(), UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskCompleted)))
		}

		// After L1 (id=3) and first L0 (id=1) publish, drop second L0 (id=2) before its turn.
		var origUpdate func(*meta.Meta, context.Context, ...meta.UpdateOperator) error
		calls := 0
		defer mockey.Mock((*meta.Meta).UpdateSegmentsInfo).Origin(&origUpdate).To(func(mt *meta.Meta, callCtx context.Context, ops ...meta.UpdateOperator) error {
			calls++
			err := origUpdate(mt, callCtx, ops...)
			if calls == 2 && err == nil {
				require.NoError(t, mt.UpdateDropChannelSegmentInfo(callCtx, "ch_l0_drop", nil))
			}
			return err
		}).Build().UnPatch()

		c.FinishJob(job, 300)
		retireFailedJob(t, c, 100)
		for id := int64(1); id <= 3; id++ {
			seg := c.meta.GetSegment(ctx, id)
			require.Equal(t, commonpb.SegmentState_Dropped, seg.GetState(), "segment %d must be retired", id)
		}
		require.Empty(t, c.meta.GetCompactableSegmentGroupByCollection()[100])
	})
}

func TestCopySegmentDelayedLegacyCompactionAbortedAfterRestoreCompletes(t *testing.T) {
	ctx := t.Context()
	c, job, tasks := newRestorePublicationTest(t, datapb.SegmentLevel_L0, datapb.SegmentLevel_L1, datapb.SegmentLevel_L1)
	// Simulate pre-upgrade v3.0.7 having already published segments 1 (L0) and 2 (L1),
	// while segment 3 (L1) is still Importing.
	for _, id := range []int64{1, 2} {
		require.NoError(t, c.meta.UpdateSegmentsInfo(ctx, meta.UpdateStatusOperator(id, commonpb.SegmentState_Flushed), meta.UpdateIsImporting(id, false)))
		require.NoError(t, c.copyMeta.UpdateTask(ctx, tasks[id-1].GetTaskId(), UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskCompleted)))
	}
	require.NoError(t, c.meta.UpdateSegmentsInfo(ctx, meta.UpdateBinlogsOperator(1, nil, nil, []*datapb.FieldBinlog{meta.GetFieldBinlogIDs(100, 1)}, nil)))

	dm, err := ctask.NewCompactionTaskMeta(ctx, c.meta.Catalog)
	require.NoError(t, err)
	legacyStartSec := time.Now().Add(-time.Minute).Unix()
	legacyProto := &datapb.CompactionTask{
		PlanID: 9001, TriggerID: 9000, CollectionID: 100, PartitionID: 10, Channel: "ch1",
		Type: datapb.CompactionType_Level0DeleteCompaction, State: datapb.CompactionTaskState_executing,
		NodeID: 1, StartTime: legacyStartSec, InputSegments: []int64{1}, Pos: &msgpb.MsgPosition{Timestamp: 1000},
	}
	require.NoError(t, dm.SaveCompactionTask(ctx, legacyProto))
	legacyComp := ctask.NewL0CompactionTask(legacyProto, nil, c.meta, dm)

	c.meta.HasActiveCopySegmentJob = func(id int64) bool {
		return c.copyMeta.CountJobBy(ctx, WithCopyJobCollectionID(id),
			WithoutCopyJobStates(datapb.CopySegmentJobState_CopySegmentJobCompleted, datapb.CopySegmentJobState_CopySegmentJobFailed)) > 0
	}
	c.meta.HasRestoreCompletedAfter = func(id int64, startTimeSec int64) bool {
		jobs := c.copyMeta.GetJobBy(ctx, WithCopyJobCollectionID(id), WithCopyJobStates(datapb.CopySegmentJobState_CopySegmentJobCompleted))
		for _, j := range jobs {
			if startTimeSec <= 0 || int64(j.GetCompleteTs()/uint64(time.Second)) >= startTimeSec {
				return true
			}
		}
		return false
	}

	// Final copy task completes and FinishJob completes the restore (IsCollectionRestoring becomes false).
	require.NoError(t, SyncCopySegmentTask(tasks[2], &datapb.QueryCopySegmentResponse{
		State:          datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
		SegmentResults: []*datapb.CopySegmentResult{{SegmentId: 3}},
	}, c.copyMeta, c.meta, nil))
	c.CheckCopyingJob(job)
	require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobCompleted, c.copyMeta.GetJob(ctx, 100).GetState())
	require.False(t, c.meta.IsCollectionRestoring(100))

	// Delayed legacy L0 compaction returns completed after restore finished and must be aborted.
	legacyComp.QueryTaskOnWorker(stubL0WorkerCluster{result: &datapb.CompactionPlanResult{
		PlanID:   9001,
		State:    datapb.CompactionTaskState_completed,
		Segments: []*datapb.CompactionSegment{{SegmentID: 2, Deltalogs: []*datapb.FieldBinlog{meta.GetFieldBinlogIDs(100, 10)}}},
	}})
	require.Equal(t, datapb.CompactionTaskState_failed, legacyComp.GetTaskProto().GetState())
	require.Equal(t, commonpb.SegmentState_Flushed, c.meta.GetSegment(ctx, 1).GetState())

	// A fresh L0 compaction started strictly after CompleteTs commits cleanly.
	freshProto := &datapb.CompactionTask{
		PlanID: 9002, TriggerID: 9002, CollectionID: 100, PartitionID: 10, Channel: "ch1",
		Type: datapb.CompactionType_Level0DeleteCompaction, State: datapb.CompactionTaskState_executing,
		NodeID: 1, StartTime: time.Now().Add(time.Minute).Unix(), InputSegments: []int64{1}, Pos: &msgpb.MsgPosition{Timestamp: 1000},
	}
	require.NoError(t, dm.SaveCompactionTask(ctx, freshProto))
	freshComp := ctask.NewL0CompactionTask(freshProto, nil, c.meta, dm)
	freshComp.QueryTaskOnWorker(stubL0WorkerCluster{result: &datapb.CompactionPlanResult{
		PlanID: 9002,
		State:  datapb.CompactionTaskState_completed,
		Segments: []*datapb.CompactionSegment{
			{SegmentID: 2, Deltalogs: []*datapb.FieldBinlog{meta.GetFieldBinlogIDs(100, 11)}},
			{SegmentID: 3, Deltalogs: []*datapb.FieldBinlog{meta.GetFieldBinlogIDs(100, 12)}},
		},
	}})
	require.Equal(t, datapb.CompactionTaskState_completed, freshComp.GetTaskProto().GetState())
	require.Equal(t, commonpb.SegmentState_Dropped, c.meta.GetSegment(ctx, 1).GetState())
}

// The scheduler drops a finished task on its worker once. GC must still remove the job
// when that drop or the following catalog write failed, or when DataCoord restarted.
func TestCheckGC_DropsTaskStillAssignedToWorker(t *testing.T) {
	ctx := context.Background()
	const jobID, taskID, nodeID = int64(1003), int64(2003), int64(10)
	nospace := errors.New("etcdserver: mvcc: database space exceeded")
	expired := tsoutil.ComposeTSByTime(time.Now().Add(-time.Hour))

	for _, state := range []struct {
		job  datapb.CopySegmentJobState
		task datapb.CopySegmentTaskState
	}{
		{datapb.CopySegmentJobState_CopySegmentJobCompleted, datapb.CopySegmentTaskState_CopySegmentTaskCompleted},
		{datapb.CopySegmentJobState_CopySegmentJobFailed, datapb.CopySegmentTaskState_CopySegmentTaskFailed},
	} {
		setup := func(t *testing.T, cleanupTs uint64) (metastore.DataCoordCatalog, *Checker, *session.MockCluster) {
			catalog := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "", "")
			require.NoError(t, catalog.SaveCopySegmentJob(ctx, &datapb.CopySegmentJob{JobId: jobID, State: state.job, CleanupTs: cleanupTs}))
			require.NoError(t, catalog.SaveCopySegmentTask(ctx, &datapb.CopySegmentTask{TaskId: taskID, JobId: jobID, NodeId: nodeID, State: state.task}))
			// Load from the catalog, as after a restart: the scheduler does not know this task.
			jobs, err := NewCopySegmentMeta(ctx, catalog, nil, nil, nil, nil)
			require.NoError(t, err)
			cluster := session.NewMockCluster(t)
			checker := NewCopySegmentChecker(ctx, nil, nil, nil, jobs).(*Checker)
			checker.Cluster = cluster
			return catalog, checker, cluster
		}
		gc := func(t *testing.T, catalog metastore.DataCoordCatalog, checker *Checker, left int) {
			checker.CheckGC(checker.copyMeta.GetJob(ctx, jobID))
			jobs, err := catalog.ListCopySegmentJobs(ctx)
			require.NoError(t, err)
			require.Len(t, jobs, left)
			tasks, err := catalog.ListCopySegmentTasks(ctx)
			require.NoError(t, err)
			require.Len(t, tasks, left)
		}

		t.Run(state.job.String(), func(t *testing.T) {
			t.Run("already dropped by the scheduler", func(t *testing.T) {
				catalog, checker, cluster := setup(t, expired)
				cluster.EXPECT().DropCopySegment(nodeID, taskID).Return(nil).Once()
				checker.copyMeta.GetTask(ctx, taskID).DropTaskOnWorker(cluster)
				tasks, err := catalog.ListCopySegmentTasks(ctx)
				require.NoError(t, err)
				require.EqualValues(t, meta.NullNodeID, tasks[0].GetNodeId())
				gc(t, catalog, checker, 0)
			})
			t.Run("drop fails once", func(t *testing.T) {
				catalog, checker, cluster := setup(t, expired)
				cluster.EXPECT().DropCopySegment(nodeID, taskID).Return(merr.ErrServiceUnavailable).Times(2)
				checker.copyMeta.GetTask(ctx, taskID).DropTaskOnWorker(cluster)
				gc(t, catalog, checker, 1)
				cluster.EXPECT().DropCopySegment(nodeID, taskID).Return(nil).Once()
				gc(t, catalog, checker, 0)
			})
			t.Run("node is gone and etcd accepts only deletes", func(t *testing.T) {
				catalog, checker, cluster := setup(t, expired)
				cluster.EXPECT().DropCopySegment(nodeID, taskID).Return(merr.WrapErrNodeNotFound(nodeID)).Times(2)
				save := mockey.Mock((*kvdatacoord.Catalog).SaveCopySegmentTask).Return(nospace).Build()
				defer save.UnPatch()
				checker.copyMeta.GetTask(ctx, taskID).DropTaskOnWorker(cluster)
				require.Equal(t, 1, save.Times())
				gc(t, catalog, checker, 0)
				require.Equal(t, 1, save.Times())
			})
			t.Run("retention not reached", func(t *testing.T) {
				catalog, checker, _ := setup(t, tsoutil.ComposeTSByTime(time.Now().Add(time.Hour)))
				gc(t, catalog, checker, 1)
			})
		})
	}
}
