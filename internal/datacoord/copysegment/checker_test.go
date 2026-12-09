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
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	kvdatacoord "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

type copyGroupingMetaTarget struct{ CopySegmentMeta }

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
