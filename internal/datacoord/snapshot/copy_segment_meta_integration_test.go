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

package snapshot

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/datacoord/copysegment"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/mocks"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// TestUpdateJobStateAndReleaseRef_UnpinsOnTerminal verifies that transitioning a
// job to Completed with PinId>0 unpins the source snapshot exactly once.
func TestUpdateJobStateAndReleaseRef_UnpinsOnTerminal(t *testing.T) {
	catalog := mocks.NewDataCoordCatalog(t)
	catalog.EXPECT().List(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(metastore.ListResult{}, nil).Maybe()
	catalog.EXPECT().SaveCopySegmentJob(mock.Anything, mock.Anything).Return(nil).Maybe()

	snapMeta := &SnapshotMeta{}
	unpinCalls := 0
	var unpinPinID int64
	mockUnpin := mockey.Mock((*SnapshotMeta).UnpinSnapshot).To(
		func(_ *SnapshotMeta, _ context.Context, pinID int64) (int64, string, int, error) {
			unpinCalls++
			unpinPinID = pinID
			return 0, "", 0, nil
		}).Build()
	defer mockUnpin.UnPatch()

	copyMeta := &copysegment.Meta{
		Catalog:      catalog,
		SnapshotMeta: snapMeta,
		Jobs:         map[int64]copysegment.CopySegmentJob{},
		Tasks:        copysegment.NewCopySegmentTasks(),
	}

	jobID := int64(777)
	job := &copysegment.Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:              jobID,
			CollectionId:       1,
			SourceCollectionId: 1,
			SnapshotName:       "snap_pin",
			State:              datapb.CopySegmentJobState_CopySegmentJobExecuting,
			PinId:              42,
		},
		Tr: timerecord.NewTimeRecorder("test"),
	}
	copyMeta.Jobs[jobID] = job

	err := copyMeta.UpdateJobStateAndReleaseRef(context.TODO(), jobID,
		copysegment.UpdateCopyJobState(datapb.CopySegmentJobState_CopySegmentJobCompleted))
	assert.NoError(t, err)
	assert.Equal(t, 1, unpinCalls, "UnpinSnapshot must be called exactly once on terminal transition")
	assert.Equal(t, int64(42), unpinPinID, "Unpin must be called with job.PinId")

	// Second terminal call: already terminal → must not Unpin again.
	err = copyMeta.UpdateJobStateAndReleaseRef(context.TODO(), jobID,
		copysegment.UpdateCopyJobState(datapb.CopySegmentJobState_CopySegmentJobCompleted))
	assert.NoError(t, err)
	assert.Equal(t, 1, unpinCalls, "Double terminal transition must not double-unpin")
}

// TestUpdateJobStateAndReleaseRef_SkipsUnpinForLegacyJob verifies jobs persisted
// before the pin refactor (PinId=0) skip Unpin and do not panic on nil snapshotMeta.
func TestUpdateJobStateAndReleaseRef_SkipsUnpinForLegacyJob(t *testing.T) {
	catalog := mocks.NewDataCoordCatalog(t)
	catalog.EXPECT().List(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(metastore.ListResult{}, nil).Maybe()
	catalog.EXPECT().SaveCopySegmentJob(mock.Anything, mock.Anything).Return(nil).Maybe()

	unpinCalled := false
	mockUnpin := mockey.Mock((*SnapshotMeta).UnpinSnapshot).To(
		func(_ *SnapshotMeta, _ context.Context, _ int64) (int64, string, int, error) {
			unpinCalled = true
			return 0, "", 0, nil
		}).Build()
	defer mockUnpin.UnPatch()

	// snapshotMeta=nil is allowed because PinId==0 short-circuits before Unpin.
	copyMeta := &copysegment.Meta{
		Catalog: catalog,
		Jobs:    map[int64]copysegment.CopySegmentJob{},
		Tasks:   copysegment.NewCopySegmentTasks(),
	}

	jobID := int64(888)
	job := &copysegment.Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:              jobID,
			CollectionId:       1,
			SourceCollectionId: 1,
			SnapshotName:       "snap_legacy",
			State:              datapb.CopySegmentJobState_CopySegmentJobExecuting,
			// PinId intentionally zero (pre-refactor job).
		},
		Tr: timerecord.NewTimeRecorder("test"),
	}
	copyMeta.Jobs[jobID] = job

	err := copyMeta.UpdateJobStateAndReleaseRef(context.TODO(), jobID,
		copysegment.UpdateCopyJobState(datapb.CopySegmentJobState_CopySegmentJobFailed))
	assert.NoError(t, err)
	assert.False(t, unpinCalled, "UnpinSnapshot must not be called for legacy job (PinId=0)")
}

// TestUpdateJobStateAndReleaseRef_UnpinErrorSwallowed verifies that when UnpinSnapshot
// returns an error the state transition is still persisted, and the caller receives nil.
// The pin is expected to self-expire via TTL — failing the state machine would double-drive it.
func TestUpdateJobStateAndReleaseRef_UnpinErrorSwallowed(t *testing.T) {
	catalog := mocks.NewDataCoordCatalog(t)
	catalog.EXPECT().List(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(metastore.ListResult{}, nil).Maybe()
	catalog.EXPECT().SaveCopySegmentJob(mock.Anything, mock.Anything).Return(nil).Maybe()

	unpinCalls := 0
	mockUnpin := mockey.Mock((*SnapshotMeta).UnpinSnapshot).To(
		func(_ *SnapshotMeta, _ context.Context, _ int64) (int64, string, int, error) {
			unpinCalls++
			return 0, "", 0, errors.New("etcd unavailable")
		}).Build()
	defer mockUnpin.UnPatch()

	copyMeta := &copysegment.Meta{
		Catalog:      catalog,
		SnapshotMeta: &SnapshotMeta{},
		Jobs:         map[int64]copysegment.CopySegmentJob{},
		Tasks:        copysegment.NewCopySegmentTasks(),
	}

	jobID := int64(999)
	copyMeta.Jobs[jobID] = &copysegment.Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:              jobID,
			CollectionId:       1,
			SourceCollectionId: 1,
			SnapshotName:       "snap_err",
			State:              datapb.CopySegmentJobState_CopySegmentJobExecuting,
			PinId:              101,
		},
		Tr: timerecord.NewTimeRecorder("test"),
	}

	err := copyMeta.UpdateJobStateAndReleaseRef(context.TODO(), jobID,
		copysegment.UpdateCopyJobState(datapb.CopySegmentJobState_CopySegmentJobCompleted))

	assert.NoError(t, err, "unpin error must be swallowed — state transition already persisted")
	assert.Equal(t, 1, unpinCalls)
	// State transition happened despite unpin failure.
	assert.Equal(t, datapb.CopySegmentJobState_CopySegmentJobCompleted, copyMeta.Jobs[jobID].GetState())
}

type snapshotPinTestCatalog struct {
	metastore.DataCoordCatalog
}

// TestUpdateJobStateAndReleaseRef_CatalogSaveErrorSkipsUnpin verifies that if
// persisting the terminal state fails, UnpinSnapshot is not called.
func TestUpdateJobStateAndReleaseRef_CatalogSaveErrorSkipsUnpin(t *testing.T) {
	catalog := &snapshotPinTestCatalog{}
	mockSave := mockey.Mock((*snapshotPinTestCatalog).SaveCopySegmentJob).Return(errors.New("etcd write failed")).Build()
	defer mockSave.UnPatch()

	unpinCalls := 0
	mockUnpin := mockey.Mock((*SnapshotMeta).UnpinSnapshot).To(
		func(_ *SnapshotMeta, _ context.Context, _ int64) (int64, string, int, error) {
			unpinCalls++
			return 0, "", 0, nil
		}).Build()
	defer mockUnpin.UnPatch()

	copyMeta := &copysegment.Meta{
		Catalog:      catalog,
		SnapshotMeta: &SnapshotMeta{},
		Jobs:         map[int64]copysegment.CopySegmentJob{},
		Tasks:        copysegment.NewCopySegmentTasks(),
	}

	jobID := int64(1000)
	copyMeta.Jobs[jobID] = &copysegment.Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:              jobID,
			CollectionId:       1,
			SourceCollectionId: 1,
			SnapshotName:       "snap_save_err",
			State:              datapb.CopySegmentJobState_CopySegmentJobExecuting,
			PinId:              102,
		},
		Tr: timerecord.NewTimeRecorder("test"),
	}

	err := copyMeta.UpdateJobStateAndReleaseRef(context.TODO(), jobID,
		copysegment.UpdateCopyJobState(datapb.CopySegmentJobState_CopySegmentJobCompleted))
	assert.Error(t, err)
	assert.Equal(t, 1, mockSave.Times())
	assert.Equal(t, 0, unpinCalls, "UnpinSnapshot must not be called when terminal state persistence fails")
	assert.Equal(t, datapb.CopySegmentJobState_CopySegmentJobExecuting, copyMeta.Jobs[jobID].GetState())
}

func newTestSnapshotMetaForPin(t *testing.T, catalog metastore.DataCoordCatalog, snap *datapb.SnapshotInfo) *SnapshotMeta {
	t.Helper()
	sm := &SnapshotMeta{
		catalog:                      catalog,
		SnapshotID2Info:              typeutil.NewConcurrentMap[UniqueID, *datapb.SnapshotInfo](),
		SnapshotName2ID:              typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[string, UniqueID]](),
		CollectionID2Snapshots:       typeutil.NewConcurrentMap[UniqueID, typeutil.UniqueSet](),
		SnapshotID2RefIndex:          typeutil.NewConcurrentMap[UniqueID, *SnapshotRefIndex](),
		SegmentProtectionUntil:       make(map[int64]uint64),
		CompactionBlockedCollections: typeutil.NewUniqueSet(),
		gcBlockedCollections:         typeutil.NewUniqueSet(),
		segmentReferencedByGC:        typeutil.NewUniqueSet(),
		buildIDReferencedByGC:        typeutil.NewUniqueSet(),
		SnapshotPendingCollections:   typeutil.NewUniqueSet(),
		writer:                       &snapshotstorage.SnapshotWriter{},
	}
	sm.SnapshotID2Info.Insert(snap.GetId(), snap)
	nameMap := typeutil.NewConcurrentMap[string, UniqueID]()
	nameMap.Insert(snap.GetName(), snap.GetId())
	sm.SnapshotName2ID.Insert(snap.GetCollectionId(), nameMap)
	sm.CollectionID2Snapshots.Insert(snap.GetCollectionId(), typeutil.NewUniqueSet(snap.GetId()))
	sm.ensurePinMaps()
	return sm
}

// TestRestoreTerminalStateHiddenUntilUnpinCompletes verifies that neither
// Completed nor Failed becomes visible via GetRestoreState/ListRestoreJobs
// until the source snapshot pin is actually released, and once visible,
// DropSnapshot succeeds immediately without hitting ErrSnapshotPinned.
func TestRestoreTerminalStateHiddenUntilUnpinCompletes(t *testing.T) {
	cases := []struct {
		name             string
		internalState    datapb.CopySegmentJobState
		expectedExternal datapb.RestoreSnapshotState
		reason           string
	}{
		{
			name:             "Completed",
			internalState:    datapb.CopySegmentJobState_CopySegmentJobCompleted,
			expectedExternal: datapb.RestoreSnapshotState_RestoreSnapshotCompleted,
		},
		{
			name:             "Failed",
			internalState:    datapb.CopySegmentJobState_CopySegmentJobFailed,
			expectedExternal: datapb.RestoreSnapshotState_RestoreSnapshotFailed,
			reason:           "restore target collection dropped",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			catalog := &snapshotPinTestCatalog{}
			mockSaveJob := mockey.Mock((*snapshotPinTestCatalog).SaveCopySegmentJob).Return(nil).Build()
			defer mockSaveJob.UnPatch()

			snap := &datapb.SnapshotInfo{
				Id:           500,
				CollectionId: 10,
				Name:         "snap_barrier",
				State:        datapb.SnapshotState_SnapshotStateCommitted,
			}
			snapMeta := newTestSnapshotMetaForPin(t, catalog, snap)

			// Allow pin persistence, then block the unpin write until explicitly released.
			unpinStarted := make(chan struct{})
			unpinRelease := make(chan struct{})
			saveCalls := 0
			mockSaveSnapshot := mockey.Mock((*snapshotPinTestCatalog).SaveSnapshot).To(
				func(_ *snapshotPinTestCatalog, _ context.Context, _ *datapb.SnapshotInfo) error {
					saveCalls++
					if saveCalls == 2 {
						close(unpinStarted)
						<-unpinRelease
					}
					return nil
				}).Build()
			defer mockSaveSnapshot.UnPatch()
			pinID, _, err := snapMeta.PinSnapshot(context.TODO(), 10, "snap_barrier", 3600)
			require.NoError(t, err)
			require.Positive(t, pinID)
			require.Equal(t, 1, saveCalls)

			copyMeta := &copysegment.Meta{
				Catalog:      catalog,
				SnapshotMeta: snapMeta,
				Jobs:         map[int64]copysegment.CopySegmentJob{},
				Tasks:        copysegment.NewCopySegmentTasks(),
			}
			jobID := int64(2001)
			copyMeta.Jobs[jobID] = &copysegment.Job{
				CopySegmentJob: &datapb.CopySegmentJob{
					JobId:              jobID,
					CollectionId:       20,
					SourceCollectionId: 10,
					SnapshotName:       "snap_barrier",
					State:              datapb.CopySegmentJobState_CopySegmentJobExecuting,
					PinId:              pinID,
					StartTs:            1_000_000_000,
					TotalSegments:      1,
					CopiedSegments:     1,
				},
				Tr: timerecord.NewTimeRecorder("test"),
			}

			mgr := &Manager{
				snapshotMeta:    snapMeta,
				copySegmentMeta: copyMeta,
			}

			actions := []copysegment.UpdateCopySegmentJobAction{
				copysegment.UpdateCopyJobState(tc.internalState),
				copysegment.UpdateCopyJobCompleteTs(2_000_000_000),
			}
			if tc.reason != "" {
				actions = append(actions, copysegment.UpdateCopyJobReason(tc.reason))
			}

			done := make(chan error, 1)
			go func() {
				done <- copyMeta.UpdateJobStateAndReleaseRef(context.TODO(), jobID, actions...)
			}()

			<-unpinStarted

			// Internal state is already terminal, but external queries still see Executing.
			assert.Equal(t, tc.internalState, copyMeta.GetJob(context.TODO(), jobID).GetState())

			info, err := mgr.GetRestoreState(context.TODO(), jobID)
			require.NoError(t, err)
			assert.Equal(t, datapb.RestoreSnapshotState_RestoreSnapshotExecuting, info.GetState())
			assert.Zero(t, info.GetTimeCost())
			assert.Empty(t, info.GetReason())

			listInfos, err := mgr.ListRestoreJobs(context.TODO(), 20, 0)
			require.NoError(t, err)
			require.Len(t, listInfos, 1)
			assert.Equal(t, datapb.RestoreSnapshotState_RestoreSnapshotExecuting, listInfos[0].GetState())
			assert.Zero(t, listInfos[0].GetTimeCost())
			assert.Empty(t, listInfos[0].GetReason())

			// Release unpin and wait for completion.
			close(unpinRelease)
			require.NoError(t, <-done)

			info, err = mgr.GetRestoreState(context.TODO(), jobID)
			require.NoError(t, err)
			assert.Equal(t, tc.expectedExternal, info.GetState())
			assert.Equal(t, uint64(1000), info.GetTimeCost())
			assert.Equal(t, tc.reason, info.GetReason())

			hasPins, err := snapMeta.HasActivePins(context.TODO(), 10, "snap_barrier")
			require.NoError(t, err)
			assert.False(t, hasPins)

			// DropSnapshot now succeeds without hitting ErrSnapshotPinned.
			mockDrop := mockey.Mock((*snapshotPinTestCatalog).DropSnapshot).To(
				func(_ *snapshotPinTestCatalog, _ context.Context, collectionID, snapshotID int64) error {
					assert.Equal(t, int64(10), collectionID)
					assert.Equal(t, int64(500), snapshotID)
					return nil
				}).Build()
			defer mockDrop.UnPatch()
			mockWriterDrop := mockey.Mock((*snapshotstorage.SnapshotWriter).Drop).Return(nil).Build()
			defer mockWriterDrop.UnPatch()
			mockRebuild := mockey.Mock((*SnapshotMeta).RebuildAllSegmentProtection).Return().Build()
			defer mockRebuild.UnPatch()

			err = snapMeta.DropSnapshot(context.TODO(), 10, "snap_barrier")
			assert.NoError(t, err)
			assert.Equal(t, 3, saveCalls)
			assert.Equal(t, 1, mockDrop.Times())
		})
	}
}

// TestRestoreCheckerCompensatesUnpinAfterFailureOrRestart verifies that when
// the initial UnpinSnapshot fails (or DataCoord restarts after persisting the
// terminal state), Checker.Start/checkGC retries the unpin idempotently and
// subsequent ticks fast-path without writing to catalog.
func TestRestoreCheckerCompensatesUnpinAfterFailureOrRestart(t *testing.T) {
	catalog := &snapshotPinTestCatalog{}
	mockSaveJob := mockey.Mock((*snapshotPinTestCatalog).SaveCopySegmentJob).Return(nil).Build()
	defer mockSaveJob.UnPatch()

	snap := &datapb.SnapshotInfo{
		Id:            501,
		CollectionId:  11,
		Name:          "snap_retry",
		State:         datapb.SnapshotState_SnapshotStateCommitted,
		PinIds:        []int64{303},
		PinExpireAtMs: map[int64]int64{303: time.Now().Add(time.Hour).UnixMilli()},
	}
	snapMeta := newTestSnapshotMetaForPin(t, catalog, snap)
	snapMeta.pinID2SnapshotID.Insert(303, 501)

	copyMeta := &copysegment.Meta{
		Catalog:      catalog,
		SnapshotMeta: snapMeta,
		Jobs:         map[int64]copysegment.CopySegmentJob{},
		Tasks:        copysegment.NewCopySegmentTasks(),
	}
	jobID := int64(2002)
	copyMeta.Jobs[jobID] = &copysegment.Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:              jobID,
			CollectionId:       21,
			SourceCollectionId: 11,
			SnapshotName:       "snap_retry",
			State:              datapb.CopySegmentJobState_CopySegmentJobExecuting,
			PinId:              303,
		},
		Tr: timerecord.NewTimeRecorder("test"),
	}

	mgr := &Manager{
		snapshotMeta:    snapMeta,
		copySegmentMeta: copyMeta,
	}

	// First UnpinSnapshot fails; terminal state is persisted, external state stays Executing.
	var saveCalls atomic.Int32
	mockSaveSnapshot := mockey.Mock((*snapshotPinTestCatalog).SaveSnapshot).To(
		func(_ *snapshotPinTestCatalog, _ context.Context, _ *datapb.SnapshotInfo) error {
			if saveCalls.Add(1) == 1 {
				return errors.New("transient etcd error")
			}
			return nil
		}).Build()
	defer mockSaveSnapshot.UnPatch()
	err := copyMeta.UpdateJobStateAndReleaseRef(context.TODO(), jobID,
		copysegment.UpdateCopyJobState(datapb.CopySegmentJobState_CopySegmentJobCompleted))
	require.NoError(t, err)
	assert.Equal(t, datapb.CopySegmentJobState_CopySegmentJobCompleted, copyMeta.GetJob(context.TODO(), jobID).GetState())

	info, err := mgr.GetRestoreState(context.TODO(), jobID)
	require.NoError(t, err)
	assert.Equal(t, datapb.RestoreSnapshotState_RestoreSnapshotExecuting, info.GetState())

	// Next SaveSnapshot (invoked by checker GC compensation) succeeds; only 1 write
	// should happen even across multiple checker ticks.
	checker := copysegment.NewCopySegmentChecker(context.TODO(), nil, nil, nil, copyMeta).(*copysegment.Checker)
	checker.SnapshotSource = snapMeta
	checkerDone := make(chan struct{})
	go func() {
		defer close(checkerDone)
		checker.Start()
	}()
	defer func() {
		checker.Close()
		<-checkerDone
	}()

	require.Eventually(t, func() bool {
		hasPins, checkErr := snapMeta.HasActivePins(context.TODO(), 11, "snap_retry")
		return checkErr == nil && !hasPins
	}, 5*time.Second, 50*time.Millisecond)

	info, err = mgr.GetRestoreState(context.TODO(), jobID)
	require.NoError(t, err)
	assert.Equal(t, datapb.RestoreSnapshotState_RestoreSnapshotCompleted, info.GetState())
	assert.Equal(t, int32(2), saveCalls.Load())
}

// TestRestoreCheckerGCsJobWithExpiredPinWhenSaveSnapshotFails verifies that an
// expired snapshot pin whose UnpinSnapshot PUT keeps failing (e.g. etcd NOSPACE)
// does not block DELETE-based GC of elapsed copy-segment jobs and tasks.
func TestRestoreCheckerGCsJobWithExpiredPinWhenSaveSnapshotFails(t *testing.T) {
	catalog := &snapshotPinTestCatalog{}
	var saveSnapshotCalls, dropTaskCalls, dropJobCalls atomic.Int32
	mockSaveSnapshot := mockey.Mock((*snapshotPinTestCatalog).SaveSnapshot).To(
		func(_ *snapshotPinTestCatalog, _ context.Context, _ *datapb.SnapshotInfo) error {
			saveSnapshotCalls.Add(1)
			return errors.New("etcdserver: mvcc: database space exceeded")
		}).Build()
	defer mockSaveSnapshot.UnPatch()
	mockSaveTask := mockey.Mock((*snapshotPinTestCatalog).SaveCopySegmentTask).Return(nil).Build()
	defer mockSaveTask.UnPatch()
	mockDropTask := mockey.Mock((*snapshotPinTestCatalog).DropCopySegmentTask).To(
		func(_ *snapshotPinTestCatalog, _ context.Context, _ int64) error {
			dropTaskCalls.Add(1)
			return nil
		}).Build()
	defer mockDropTask.UnPatch()
	mockDropJob := mockey.Mock((*snapshotPinTestCatalog).DropCopySegmentJob).To(
		func(_ *snapshotPinTestCatalog, _ context.Context, _ int64) error {
			dropJobCalls.Add(1)
			return nil
		}).Build()
	defer mockDropJob.UnPatch()

	// Real SnapshotMeta with an expired pin that is still indexed in memory.
	snap := &datapb.SnapshotInfo{
		Id:            502,
		CollectionId:  12,
		Name:          "snap_expired_nospace",
		State:         datapb.SnapshotState_SnapshotStateCommitted,
		PinIds:        []int64{404},
		PinExpireAtMs: map[int64]int64{404: time.Now().Add(-time.Minute).UnixMilli()},
	}
	snapMeta := newTestSnapshotMetaForPin(t, catalog, snap)
	snapMeta.pinID2SnapshotID.Insert(404, 502)
	require.False(t, snapMeta.IsPinActive(404))

	copyMeta := &copysegment.Meta{
		Catalog:      catalog,
		SnapshotMeta: snapMeta,
		Jobs:         map[int64]copysegment.CopySegmentJob{},
		Tasks:        copysegment.NewCopySegmentTasks(),
	}
	jobID := int64(2003)
	copyMeta.Jobs[jobID] = &copysegment.Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:              jobID,
			CollectionId:       22,
			SourceCollectionId: 12,
			SnapshotName:       "snap_expired_nospace",
			State:              datapb.CopySegmentJobState_CopySegmentJobCompleted,
			PinId:              404,
			CleanupTs:          tsoutil.ComposeTSByTime(time.Now().Add(-time.Hour)),
		},
		Tr: timerecord.NewTimeRecorder("test"),
	}
	task := &copysegment.Task{
		CopyMeta: copyMeta,
		Tr:       timerecord.NewTimeRecorder("test task"),
		Times:    taskcommon.NewTimes(),
	}
	task.Task.Store(&datapb.CopySegmentTask{
		TaskId:       3001,
		JobId:        jobID,
		CollectionId: 22,
		NodeId:       meta.NullNodeID,
		State:        datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
	})
	require.NoError(t, copyMeta.AddTask(context.TODO(), task))

	checker := copysegment.NewCopySegmentChecker(context.TODO(), nil, nil, nil, copyMeta).(*copysegment.Checker)
	checker.SnapshotSource = snapMeta
	checkerDone := make(chan struct{})
	go func() {
		defer close(checkerDone)
		checker.Start()
	}()
	defer func() {
		checker.Close()
		<-checkerDone
	}()

	require.Eventually(t, func() bool {
		return copyMeta.GetJob(context.TODO(), jobID) == nil &&
			len(copyMeta.GetTasksByJobID(context.TODO(), jobID)) == 0
	}, 5*time.Second, 50*time.Millisecond)

	assert.GreaterOrEqual(t, saveSnapshotCalls.Load(), int32(1))
	assert.Equal(t, int32(1), dropTaskCalls.Load())
	assert.Equal(t, int32(1), dropJobCalls.Load())
}

// TestRestoreDelayedUnpinPreservesTerminalVisibilityBeforeGC verifies that when
// unpinning is delayed (or the initial post-unpin CleanupTs write fails/restarts),
// CleanupTs starts only after the pin is no longer active, so the job is NOT
// deleted in the same tick and callers can observe its terminal state, reason,
// and time cost.
func TestRestoreDelayedUnpinPreservesTerminalVisibilityBeforeGC(t *testing.T) {
	catalog := &snapshotPinTestCatalog{}
	var saveJobCalls, dropJobCalls atomic.Int32
	mockSaveJob := mockey.Mock((*snapshotPinTestCatalog).SaveCopySegmentJob).To(
		func(_ *snapshotPinTestCatalog, _ context.Context, _ *datapb.CopySegmentJob) error {
			// Call 1: persist terminal state (CleanupTs == 0) succeeds.
			// Call 2: post-unpin CleanupTs persistence fails transiently (simulates restart/PUT failure).
			// Call 3+: checkGC persists CleanupTs after pin is already gone.
			if saveJobCalls.Add(1) == 2 {
				return errors.New("transient catalog error saving cleanup ts")
			}
			return nil
		}).Build()
	defer mockSaveJob.UnPatch()
	mockDropJob := mockey.Mock((*snapshotPinTestCatalog).DropCopySegmentJob).To(
		func(_ *snapshotPinTestCatalog, _ context.Context, _ int64) error {
			dropJobCalls.Add(1)
			return nil
		}).Build()
	defer mockDropJob.UnPatch()
	mockSaveSnapshot := mockey.Mock((*snapshotPinTestCatalog).SaveSnapshot).Return(nil).Build()
	defer mockSaveSnapshot.UnPatch()

	snap := &datapb.SnapshotInfo{
		Id:            503,
		CollectionId:  13,
		Name:          "snap_visibility",
		State:         datapb.SnapshotState_SnapshotStateCommitted,
		PinIds:        []int64{505},
		PinExpireAtMs: map[int64]int64{505: time.Now().Add(time.Hour).UnixMilli()},
	}
	snapMeta := newTestSnapshotMetaForPin(t, catalog, snap)
	snapMeta.pinID2SnapshotID.Insert(505, 503)

	copyMeta := &copysegment.Meta{
		Catalog:      catalog,
		SnapshotMeta: snapMeta,
		Jobs:         map[int64]copysegment.CopySegmentJob{},
		Tasks:        copysegment.NewCopySegmentTasks(),
	}
	jobID := int64(2004)
	copyMeta.Jobs[jobID] = &copysegment.Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:              jobID,
			CollectionId:       23,
			SourceCollectionId: 13,
			SnapshotName:       "snap_visibility",
			State:              datapb.CopySegmentJobState_CopySegmentJobExecuting,
			PinId:              505,
			StartTs:            1_000_000_000,
		},
		Tr: timerecord.NewTimeRecorder("test"),
	}

	mgr := &Manager{
		snapshotMeta:    snapMeta,
		copySegmentMeta: copyMeta,
	}

	err := copyMeta.UpdateJobStateAndReleaseRef(context.TODO(), jobID,
		copysegment.UpdateCopyJobState(datapb.CopySegmentJobState_CopySegmentJobFailed),
		copysegment.UpdateCopyJobReason("copy task failed"),
		copysegment.UpdateCopyJobCompleteTs(3_000_000_000))
	require.NoError(t, err)

	// Unpin succeeded, but post-unpin CleanupTs persistence failed, leaving CleanupTs == 0.
	assert.False(t, snapMeta.IsPinActive(505))
	assert.Zero(t, copyMeta.GetJob(context.TODO(), jobID).GetCleanupTs())

	// Checker runs: even though UnpinSnapshot fast-paths (pin already removed) and
	// CleanupTs was 0, checkGC must set a future CleanupTs instead of removing the job.
	checker := copysegment.NewCopySegmentChecker(context.TODO(), nil, nil, nil, copyMeta).(*copysegment.Checker)
	checker.SnapshotSource = snapMeta
	checkerDone := make(chan struct{})
	go func() {
		defer close(checkerDone)
		checker.Start()
	}()
	defer func() {
		checker.Close()
		<-checkerDone
	}()

	require.Eventually(t, func() bool {
		job := copyMeta.GetJob(context.TODO(), jobID)
		return job != nil && job.GetCleanupTs() > 0
	}, 5*time.Second, 50*time.Millisecond)

	assert.Zero(t, dropJobCalls.Load(), "job must not be GC'd before retention elapses")
	info, err := mgr.GetRestoreState(context.TODO(), jobID)
	require.NoError(t, err)
	assert.Equal(t, datapb.RestoreSnapshotState_RestoreSnapshotFailed, info.GetState())
	assert.Equal(t, "copy task failed", info.GetReason())
	assert.Equal(t, uint64(2000), info.GetTimeCost())
}
