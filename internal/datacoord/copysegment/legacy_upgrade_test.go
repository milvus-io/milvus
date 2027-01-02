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
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

type stubSnapshotUnpinner struct {
	SnapshotSource
	unpinned []int64
}

func (u *stubSnapshotUnpinner) UnpinSnapshot(_ context.Context, pinID int64) (int64, string, int, error) {
	u.unpinned = append(u.unpinned, pinID)
	return 0, "", 0, nil
}

func (u *stubSnapshotUnpinner) IsPinActive(int64) bool { return false }

func loadUpgradeCopies(t *testing.T, m *meta.Meta, source SnapshotSource) CopySegmentMeta {
	t.Helper()
	copies, err := NewCopySegmentMeta(t.Context(), m.Catalog, m, nil, source, nil)
	require.NoError(t, err)
	return copies
}

func upgradeMappings(ids ...int64) []*datapb.CopySegmentIDMapping {
	var mappings []*datapb.CopySegmentIDMapping
	for _, id := range ids {
		mappings = append(mappings, &datapb.CopySegmentIDMapping{SourceSegmentId: id + 1000, TargetSegmentId: id, PartitionId: 10})
	}
	return mappings
}

func upgradeBase(id int64, from ...int64) *datapb.SegmentInfo {
	return &datapb.SegmentInfo{
		ID: id, CollectionID: 100, PartitionID: 10, InsertChannel: "ch-1", CompactionFrom: from,
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, NumOfRows: 10,
		Binlogs: []*datapb.FieldBinlog{{FieldID: 101, Binlogs: []*datapb.Binlog{{LogID: id + 100, EntriesNum: 10}}}},
	}
}

func upgradeL0(id, partition int64) *datapb.SegmentInfo {
	return &datapb.SegmentInfo{
		ID: id, CollectionID: 100, PartitionID: partition, InsertChannel: "ch-1",
		State: commonpb.SegmentState_Importing, IsImporting: true, Level: datapb.SegmentLevel_L0,
		Deltalogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogID: id + 100, EntriesNum: 1}}}},
	}
}

func TestLegacyUpgradeOnlyRetiresUncommittedCopies(t *testing.T) {
	ctx := t.Context()
	m, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	pins := &stubSnapshotUnpinner{}
	copies := loadUpgradeCopies(t, m, pins)
	for _, id := range []int64{11, 12, 13, 14, 15, 16, 18} {
		seg := upgradeBase(id)
		seg.IsImporting = id == 12 || id == 14 || id == 15
		if id == 18 {
			// A committed compaction may still need this fallback parent.
			seg.State, seg.Compacted = commonpb.SegmentState_Dropped, true
		}
		require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(seg)))
	}
	for _, job := range []*datapb.CopySegmentJob{
		// A completed task, a placeholder without a task, and a missing target.
		{JobId: 100, CollectionId: 100, State: datapb.CopySegmentJobState_CopySegmentJobExecuting, PinId: 7, IdMappings: upgradeMappings(11, 12, 99)},
		{JobId: 101, CollectionId: 100, State: datapb.CopySegmentJobState_CopySegmentJobCompleted, IdMappings: upgradeMappings(13)},
		{JobId: 102, CollectionId: 100, State: datapb.CopySegmentJobState_CopySegmentJobPending, IdMappings: upgradeMappings(14)},
		{JobId: 103, CollectionId: 100, State: datapb.CopySegmentJobState_CopySegmentJobExecuting, CreatesCollection: true, IdMappings: upgradeMappings(15)},
		{JobId: 104, CollectionId: 100, State: datapb.CopySegmentJobState_CopySegmentJobFailed, Reason: "initial failure", IdMappings: upgradeMappings(16, 18)},
		{JobId: 105, CollectionId: 100, State: datapb.CopySegmentJobState_CopySegmentJobPending},
	} {
		require.NoError(t, copies.AddJob(ctx, &Job{CopySegmentJob: job}))
	}
	// One task-only mapping exercises recovery of old, incomplete job records.
	require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(upgradeBase(17))))
	worker := CreateTestCopyTask(100, 11).(*Task)
	worker.Task.Load().State = datapb.CopySegmentTaskState_CopySegmentTaskCompleted
	worker.Task.Load().IdMappings = upgradeMappings(11, 17)
	require.NoError(t, copies.AddTask(ctx, worker))

	for range 2 {
		copies = loadUpgradeCopies(t, m, pins)
		result, err := RecoverLegacyCopyJobs(ctx, m, copies)
		require.NoError(t, err)
		require.Len(t, result.Retired, 1)
		require.ElementsMatch(t, []int64{11, 12, 14, 16, 17, 99}, result.Retired[100].Collect())
		require.Empty(t, result.L0IDs)
		copies = loadUpgradeCopies(t, m, pins)
		for _, jobID := range []int64{100, 102, 105} {
			job := copies.GetJob(ctx, jobID)
			require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobFailed, job.GetState())
			require.Equal(t, LegacyRestoreFailure, job.GetReason())
		}
		require.Equal(t, "initial failure", copies.GetJob(ctx, 104).GetReason())
		require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobCompleted, copies.GetJob(ctx, 101).GetState())
		require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobExecuting, copies.GetJob(ctx, 103).GetState())
		require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskCompleted, copies.GetTask(ctx, 1001).GetState())
		for _, id := range []int64{11, 12, 14, 16, 17} {
			require.Equal(t, commonpb.SegmentState_Dropped, m.GetSegment(ctx, id).GetState())
			require.False(t, m.GetSegment(ctx, id).GetIsImporting())
		}
		require.Equal(t, commonpb.SegmentState_Flushed, m.GetSegment(ctx, 13).GetState())
		require.True(t, m.GetSegment(ctx, 18).GetCompacted())
		require.True(t, m.GetSegment(ctx, 15).GetIsImporting())
	}
	require.Equal(t, []int64{7}, pins.unpinned)
}

// Fail one real catalog update and replay the same recovery against the
// surviving records. No ancestor, source pin, or delete may be lost early.
func TestLegacyUpgradeInterruptedCompactionAndDeleteRecovery(t *testing.T) {
	ctx := t.Context()
	for _, failID := range []int64{32, 31, 11, 21} {
		t.Run(strconv.FormatInt(failID, 10), func(t *testing.T) {
			m, err := meta.NewMemoryMeta(t)
			require.NoError(t, err)
			pins := &stubSnapshotUnpinner{}
			copies := loadUpgradeCopies(t, m, pins)
			job := NewTestCopyJob(100, datapb.CopySegmentJobState_CopySegmentJobExecuting).(*Job)
			job.IdMappings, job.PinId = upgradeMappings(11, 21), 1
			require.NoError(t, copies.AddJob(ctx, job))
			// 32 shares parent 11 with 31. 33 has a retired parent, so the
			// compaction was published and its data still needs L0 deletes.
			for _, seg := range []*datapb.SegmentInfo{
				upgradeBase(11), upgradeBase(31, 11), upgradeBase(32, 11, 31),
				upgradeBase(33, 11, 99), upgradeL0(21, common.AllPartitionsID),
			} {
				require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(seg)))
			}
			catalog := &legacyCopyPublicationCatalog{GenericCatalog: m.Catalog, failID: failID}
			m.Catalog = catalog
			_, err = RecoverLegacyCopyJobs(ctx, m, copies)
			require.ErrorContains(t, err, "catalog write failed")
			require.Empty(t, pins.unpinned)
			require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobExecuting, copies.GetJob(ctx, 100).GetState())
			require.True(t, m.GetSegment(ctx, 21).GetIsImporting())
			if failID != 21 {
				require.Equal(t, commonpb.SegmentState_Flushed, m.GetSegment(ctx, 11).GetState())
			}
			if failID == 32 {
				require.Equal(t, commonpb.SegmentState_Flushed, m.GetSegment(ctx, 31).GetState())
			}
			m, err = meta.NewMeta(ctx, catalog.GenericCatalog, nil, meta.NewMetaStoreWithCollections(catalog.GenericCatalog, 100), nil, meta.NoDomainMetas)
			require.NoError(t, err)
			t.Cleanup(m.CloseManifestCommitExecutor)
			copies = loadUpgradeCopies(t, m, pins)
			result, err := RecoverLegacyCopyJobs(ctx, m, copies)
			require.NoError(t, err)
			require.Equal(t, []int64{1}, pins.unpinned)
			require.Equal(t, []int64{21}, result.L0IDs[100])
			for _, id := range []int64{11, 31, 32} {
				require.Equal(t, commonpb.SegmentState_Dropped, m.GetSegment(ctx, id).GetState())
			}
			require.Equal(t, commonpb.SegmentState_Flushed, m.GetSegment(ctx, 33).GetState())
			require.Equal(t, commonpb.SegmentState_Flushed, m.GetSegment(ctx, 21).GetState())
			require.False(t, m.GetSegment(ctx, 21).GetIsImporting())
			// Restart after the segment writes but before the view was rebuilt.
			restarted, err := RecoverLegacyCopyJobs(ctx, m, loadUpgradeCopies(t, m, pins))
			require.NoError(t, err)
			require.ElementsMatch(t, []int64{11, 31, 32}, restarted.Retired[100].Collect())
		})
	}
}

func TestLegacyUpgradeDoesNotPublishDeletesForOtherWrites(t *testing.T) {
	ctx := t.Context()
	m, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	copies := loadUpgradeCopies(t, m, nil)
	for _, id := range []int64{11, 12} {
		job := NewTestCopyJob(id, datapb.CopySegmentJobState_CopySegmentJobExecuting).(*Job)
		job.IdMappings = upgradeMappings(id)
		if id == 11 {
			job.IdMappings = upgradeMappings(id, 21)
		}
		require.NoError(t, copies.AddJob(ctx, job))
		require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(upgradeBase(id))))
	}
	require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(upgradeL0(21, common.AllPartitionsID))))
	for i, state := range []commonpb.SegmentState{
		commonpb.SegmentState_Growing, commonpb.SegmentState_Sealed, commonpb.SegmentState_Flushed,
	} {
		write := upgradeBase(50 + int64(i))
		write.State = state
		require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(write)))
	}
	// A compaction of ordinary writes still has no restored rows.
	for _, seg := range []*datapb.SegmentInfo{upgradeBase(53), upgradeBase(54, 53), upgradeBase(55, 54), upgradeBase(56, 54)} {
		if seg.ID == 53 || seg.ID == 54 {
			seg.State, seg.Compacted = commonpb.SegmentState_Dropped, true
		}
		require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(seg)))
	}
	// A write failure in another job must leave the delete private.
	catalog := m.Catalog
	m.Catalog = &legacyCopyPublicationCatalog{GenericCatalog: catalog, failID: 12}
	_, err = RecoverLegacyCopyJobs(ctx, m, copies)
	require.ErrorContains(t, err, "catalog write failed")
	require.True(t, m.GetSegment(ctx, 21).GetIsImporting())
	m.Catalog = catalog
	for range 2 {
		result, err := RecoverLegacyCopyJobs(ctx, m, loadUpgradeCopies(t, m, nil))
		require.NoError(t, err)
		require.Empty(t, result.L0IDs)
		require.ElementsMatch(t, []int64{11, 12, 21}, result.Retired[100].Collect())
		for _, id := range []int64{11, 12, 21} {
			require.Equal(t, commonpb.SegmentState_Dropped, m.GetSegment(ctx, id).GetState())
		}
		require.Equal(t, commonpb.SegmentState_Growing, m.GetSegment(ctx, 50).GetState())
		require.Equal(t, commonpb.SegmentState_Sealed, m.GetSegment(ctx, 51).GetState())
		for _, id := range []int64{52, 55, 56} {
			require.Equal(t, commonpb.SegmentState_Flushed, m.GetSegment(ctx, id).GetState())
		}
	}
}

func TestLegacyUpgradeDeleteOwnership(t *testing.T) {
	ctx := t.Context()
	m, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	copies := loadUpgradeCopies(t, m, nil)
	job := NewTestCopyJob(100, datapb.CopySegmentJobState_CopySegmentJobFailed).(*Job)
	job.IdMappings = upgradeMappings(21, 22, 23, 24, 25, 26)
	require.NoError(t, copies.AddJob(ctx, job))
	unrelated := upgradeL0(23, 10)
	unrelated.InsertChannel = "ch-2"
	placeholder := upgradeL0(24, 10)
	placeholder.Deltalogs = []*datapb.FieldBinlog{{}}
	manifest := upgradeL0(25, 10)
	manifest.Deltalogs, manifest.StorageVersion = nil, storage.StorageV3
	manifest.ManifestPath = packed.MarshalManifestPath("files/insert_log/100/10/25", 1)
	retired := upgradeL0(26, 10)
	retired.State = commonpb.SegmentState_Dropped
	for _, seg := range []*datapb.SegmentInfo{
		upgradeBase(11, 90), upgradeL0(21, 10), upgradeL0(22, 20), unrelated, placeholder, manifest, retired,
	} {
		require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(seg)))
	}
	result, err := RecoverLegacyCopyJobs(ctx, m, copies)
	require.NoError(t, err)
	require.ElementsMatch(t, []int64{21, 25}, result.L0IDs[100])
	for _, id := range []int64{22, 23, 24, 26} {
		require.Equal(t, commonpb.SegmentState_Dropped, m.GetSegment(ctx, id).GetState())
	}
	for _, id := range []int64{21, 25} {
		require.Equal(t, commonpb.SegmentState_Flushed, m.GetSegment(ctx, id).GetState())
	}
}

func TestLegacyUpgradeRejectsInvalidTargets(t *testing.T) {
	for _, tc := range []struct {
		name         string
		collectionID int64
		manifest     string
	}{
		{name: "foreign", collectionID: 200},
		{name: "invalid manifest", collectionID: 100, manifest: "bad-manifest"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			m, err := meta.NewMemoryMeta(t)
			require.NoError(t, err)
			copies := loadUpgradeCopies(t, m, nil)
			job := NewTestCopyJob(100, datapb.CopySegmentJobState_CopySegmentJobExecuting).(*Job)
			job.IdMappings = upgradeMappings(21)
			require.NoError(t, copies.AddJob(ctx, job))
			require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(upgradeBase(11, 90))))
			l0 := upgradeL0(21, 10)
			l0.CollectionID, l0.Deltalogs, l0.StorageVersion, l0.ManifestPath = tc.collectionID, nil, storage.StorageV3, tc.manifest
			require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(l0)))
			_, err = RecoverLegacyCopyJobs(ctx, m, copies)
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
			require.True(t, m.GetSegment(ctx, 21).GetIsImporting())
			require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobExecuting, copies.GetJob(ctx, 100).GetState())
		})
	}
}

type legacyDropCluster struct {
	session.Cluster
	attempts []*datapb.DropCopySegmentRequest
}

func (c *legacyDropCluster) QueryCopySegment(_ int64, request *datapb.QueryCopySegmentRequest) (*datapb.QueryCopySegmentResponse, error) {
	return &datapb.QueryCopySegmentResponse{
		State: datapb.CopySegmentTaskState_CopySegmentTaskInProgress, TaskVersion: request.GetTaskVersion(),
	}, nil
}

func (c *legacyDropCluster) DropCopySegmentAttempt(_ int64, request *datapb.DropCopySegmentRequest) error {
	c.attempts = append(c.attempts, request)
	if len(c.attempts) == 1 {
		return merr.ErrServiceUnavailable
	}
	return nil
}

func TestLegacyUpgradeFailedWorkerCleanup(t *testing.T) {
	for _, tc := range []struct {
		name     string
		state    datapb.CopySegmentTaskState
		admitted bool
		poll     bool
	}{
		{name: "running", state: datapb.CopySegmentTaskState_CopySegmentTaskInProgress},
		{name: "failed with a worker", state: datapb.CopySegmentTaskState_CopySegmentTaskFailed, poll: true},
		{name: "completed reply already admitted", state: datapb.CopySegmentTaskState_CopySegmentTaskFailed, admitted: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			m, err := meta.NewMemoryMeta(t)
			require.NoError(t, err)
			root := t.TempDir()
			m.ChunkManager = storage.NewLocalChunkManager(objectstorage.RootPath(root))
			prefix := filepath.Join(root, "insert_log", "100", "10", "11") + "/"
			require.NoError(t, m.ChunkManager.Write(ctx, prefix+"artifact", []byte("orphan")))
			require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(upgradeBase(11))))
			copies := loadUpgradeCopies(t, m, nil)
			job := NewTestCopyJob(100, datapb.CopySegmentJobState_CopySegmentJobFailed).(*Job)
			job.IdMappings = upgradeMappings(11)
			require.NoError(t, copies.AddJob(ctx, job))
			worker := CreateTestCopyTask(100, 11).(*Task)
			record := worker.Task.Load()
			record.State, record.NodeId, record.TaskVersion = tc.state, 12, 3
			record.CleanupPrefixes, record.CleanupRequired = []string{prefix}, tc.admitted
			require.NoError(t, copies.AddTask(ctx, worker))
			copies = loadUpgradeCopies(t, m, nil)
			_, err = RecoverLegacyCopyJobs(ctx, m, copies)
			require.NoError(t, err)

			cluster := &legacyDropCluster{}
			scheduler := task.NewGlobalTaskScheduler(ctx, cluster)
			defer scheduler.Stop()
			recorder := &CleanupEnqueueRecorder{GlobalScheduler: scheduler, Enqueued: make(chan int64, 1)}
			inspector := NewCopySegmentInspector(ctx, m, copies, recorder).(*Inspector)
			inspector.ReloadFromMeta()
			if tc.poll {
				require.Len(t, recorder.Enqueued, 1)
				polling := copies.GetTask(ctx, <-recorder.Enqueued)
				scheduler.Enqueue(polling)
				polling.QueryTaskOnWorker(cluster)
				require.Equal(t, taskcommon.InProgress, polling.GetTaskState())
				require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskFailed, polling.GetState())
			}
			inspector.inspect()
			require.Empty(t, recorder.Enqueued)
			checker := NewCopySegmentChecker(ctx, m, nil, nil, copies).(*Checker)
			defer checker.Close()
			checker.ReleaseCopyTask = func(tk CopySegmentTask) {
				scheduler.RemoveTask(tk.GetTaskId())
				tk.DropTaskOnWorker(cluster)
			}
			failed := copies.GetJob(ctx, 100)
			checker.checkGC(failed)
			current := copies.GetTask(ctx, 1001)
			require.EqualValues(t, 12, current.GetNodeId())
			require.Equal(t, tc.admitted, current.GetCleanupRequired())
			inspector.inspect()
			require.Empty(t, recorder.Enqueued)
			checker.checkGC(failed)
			require.Len(t, cluster.attempts, 2)
			for _, request := range cluster.attempts {
				require.EqualValues(t, 1001, request.GetTaskID())
				require.EqualValues(t, 3, request.GetTaskVersion())
			}
			require.Equal(t, taskcommon.Failed, current.GetTaskState())
			copies = loadUpgradeCopies(t, m, nil)
			current = copies.GetTask(ctx, 1001)
			require.EqualValues(t, meta.NullNodeID, current.GetNodeId())
			require.True(t, current.GetCleanupRequired())
			require.NoError(t, CleanupRejectedCopy(ctx, current, m, copies))
			exists, err := m.ChunkManager.Exist(ctx, prefix+"artifact")
			require.NoError(t, err)
			require.True(t, exists)
			require.NoError(t, m.DropSegment(ctx, 11))
			require.NoError(t, CleanupRejectedCopy(ctx, current, m, copies))
			exists, err = m.ChunkManager.Exist(ctx, prefix+"artifact")
			require.NoError(t, err)
			require.False(t, exists)
			require.False(t, current.GetCleanupRequired())
			checker.CopyMeta = copies
			checker.checkGC(copies.GetJob(ctx, 100))
			require.Nil(t, copies.GetTask(ctx, 1001))
			require.Nil(t, copies.GetJob(ctx, 100))
		})
	}
}

func TestLegacyUpgradeGroupAbortBeforeFailure(t *testing.T) {
	ctx := t.Context()
	m, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	copies := loadUpgradeCopies(t, m, nil)
	base := upgradeBase(11)
	base.IsImporting = true
	require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(base)))
	job := NewTestCopyJob(100, datapb.CopySegmentJobState_CopySegmentJobExecuting).(*Job)
	job.IdMappings = upgradeMappings(11)
	require.NoError(t, copies.AddJob(ctx, job))
	require.NoError(t, copies.AddTask(ctx, CreateTestCopyTask(100, 11)))
	_, staged, err := m.StageAdmittedChange(ctx, &model.SegmentChangeGroup{
		GroupID: 1001, SourceJobID: 1001, Source: model.SegmentChangeSourceCopySegment, CollectionID: 100, NewSegmentIDs: []int64{11},
	}, true)
	require.NoError(t, err)
	require.True(t, staged)
	func() {
		abort := mockey.Mock((*meta.Meta).AbortProducerChange).Return(merr.ErrServiceUnavailable).Build()
		defer abort.UnPatch()
		_, err := RecoverLegacyCopyJobs(ctx, m, copies)
		require.ErrorIs(t, err, merr.ErrServiceUnavailable)
		require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobExecuting, copies.GetJob(ctx, 100).GetState())
	}()
	for range 2 {
		_, err := RecoverLegacyCopyJobs(ctx, m, copies)
		require.NoError(t, err)
		require.Equal(t, model.SegmentChangeStateAborted, m.ProducerChangeGroup(model.SegmentChangeSourceCopySegment, 1001, "").State)
		require.Equal(t, commonpb.SegmentState_Dropped, m.GetSegment(ctx, 11).GetState())
		require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobFailed, copies.GetJob(ctx, 100).GetState())
	}
}

type legacyJobWriteFailure struct{ metastore.GenericCatalog }

func (c legacyJobWriteFailure) Update(ctx context.Context, actions ...metastore.UpdateAction) error {
	for _, action := range actions {
		if _, ok := action.Entry.(*datapb.CopySegmentJob); ok {
			return merr.ErrServiceUnavailable
		}
	}
	return c.GenericCatalog.Update(ctx, actions...)
}

func TestLegacyUpgradeTerminalSaveBeforeUnpin(t *testing.T) {
	ctx := t.Context()
	m, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	pins := &stubSnapshotUnpinner{}
	copies := loadUpgradeCopies(t, m, pins)
	job := NewTestCopyJob(100, datapb.CopySegmentJobState_CopySegmentJobExecuting).(*Job)
	job.PinId, job.IdMappings = 7, upgradeMappings(11)
	require.NoError(t, copies.AddJob(ctx, job))
	require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(upgradeBase(11))))
	copies.(*Meta).Catalog = legacyJobWriteFailure{m.Catalog}
	_, err = RecoverLegacyCopyJobs(ctx, m, copies)
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	require.Empty(t, pins.unpinned)
	require.Equal(t, commonpb.SegmentState_Dropped, m.GetSegment(ctx, 11).GetState())
	copies = loadUpgradeCopies(t, m, pins)
	require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobExecuting, copies.GetJob(ctx, 100).GetState())
	_, err = RecoverLegacyCopyJobs(ctx, m, copies)
	require.NoError(t, err)
	require.Equal(t, []int64{7}, pins.unpinned)
}

func TestCompletedLegacyJobKeepsL0ProvenanceUntilCompaction(t *testing.T) {
	ctx := t.Context()
	m, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	copies := loadUpgradeCopies(t, m, nil)
	base, l0 := upgradeBase(11), upgradeL0(21, 10)
	l0.State, l0.IsImporting = commonpb.SegmentState_Flushed, false
	require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(base)))
	require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(l0)))
	job := NewTestCopyJob(100, datapb.CopySegmentJobState_CopySegmentJobCompleted).(*Job)
	job.IdMappings, job.CleanupTs = upgradeMappings(11, 21), tsoutil.ComposeTSByTime(time.Now().Add(-time.Hour))
	require.NoError(t, copies.AddJob(ctx, job))
	worker := CreateTestCopyTask(100, 11).(*Task)
	worker.Task.Load().State = datapb.CopySegmentTaskState_CopySegmentTaskCompleted
	worker.Task.Load().IdMappings = job.GetIdMappings()
	worker.Task.Load().NodeId = meta.NullNodeID
	require.NoError(t, copies.AddTask(ctx, worker))
	// A second L0 appears only in a task. Its last durable mapping must
	// survive even after the job and the other task have both completed.
	extra := upgradeL0(22, 10)
	extra.State, extra.IsImporting = commonpb.SegmentState_Flushed, false
	require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(extra)))
	taskOnly := CreateTestCopyTask(100, 22).(*Task)
	taskOnly.Task.Load().TaskId, taskOnly.Task.Load().NodeId = 1002, meta.NullNodeID
	taskOnly.Task.Load().State = datapb.CopySegmentTaskState_CopySegmentTaskCompleted
	require.NoError(t, copies.AddTask(ctx, taskOnly))
	checker := NewCopySegmentChecker(ctx, m, nil, nil, copies).(*Checker)
	defer checker.Close()
	checker.checkGC(job)
	copies = loadUpgradeCopies(t, m, nil)
	require.Nil(t, copies.GetTask(ctx, 1001))
	require.NotNil(t, copies.GetTask(ctx, 1002))
	require.NotNil(t, copies.GetJob(ctx, 100))
	result, err := RecoverLegacyCopyJobs(ctx, m, copies)
	require.NoError(t, err)
	require.Empty(t, result.Retired)
	require.ElementsMatch(t, []int64{21, 22}, result.L0IDs[100])
	require.NoError(t, m.UpdateSegmentsInfo(ctx, meta.AddBinlogsOperator(11, nil, nil, extra.GetDeltalogs(), nil), meta.UpdateStatusOperator(22, commonpb.SegmentState_Dropped)))
	checker.CopyMeta = copies
	checker.checkGC(copies.GetJob(ctx, 100))
	copies = loadUpgradeCopies(t, m, nil)
	require.Nil(t, copies.GetTask(ctx, 1002))
	require.NotNil(t, copies.GetJob(ctx, 100))
	result, err = RecoverLegacyCopyJobs(ctx, m, copies)
	require.NoError(t, err)
	require.Equal(t, []int64{21}, result.L0IDs[100])
	require.NoError(t, m.UpdateSegmentsInfo(ctx, meta.AddBinlogsOperator(11, nil, nil, l0.GetDeltalogs(), nil), meta.UpdateStatusOperator(21, commonpb.SegmentState_Dropped)))
	require.Empty(t, SnapshotLegacyCopyL0s(ctx, m, 100, result.L0IDs[100]))
	checker.CopyMeta = copies
	checker.checkGC(copies.GetJob(ctx, 100))
	require.Nil(t, copies.GetJob(ctx, 100))
}
