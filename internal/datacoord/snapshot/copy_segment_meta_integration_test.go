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
	kvdatacoord "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/metastore/mocks"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

// TestUpdateJobStateAndReleaseRef_UnpinsOnTerminal verifies that transitioning a
// job to Completed with PinId>0 unpins the source snapshot exactly once.
func TestUpdateJobStateAndReleaseRef_UnpinsOnTerminal(t *testing.T) {
	catalog := mocks.NewGenericCatalog(t)
	catalog.EXPECT().List(mock.Anything, mocks.TypeIn(metastore.SegmentGroupType, metastore.AnalyzeTaskType), mock.Anything, mock.Anything).Return(metastore.ListResult{}, nil).Maybe()
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.CopySegmentJobType)).Return(nil).Maybe()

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
	catalog := mocks.NewGenericCatalog(t)
	catalog.EXPECT().List(mock.Anything, mocks.TypeIn(metastore.SegmentGroupType, metastore.AnalyzeTaskType), mock.Anything, mock.Anything).Return(metastore.ListResult{}, nil).Maybe()
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.CopySegmentJobType)).Return(nil).Maybe()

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
// The checker retries the unpin. If catalog writes keep failing, the pin TTL bounds its lifetime.
func TestUpdateJobStateAndReleaseRef_UnpinErrorSwallowed(t *testing.T) {
	catalog := mocks.NewGenericCatalog(t)
	catalog.EXPECT().List(mock.Anything, mocks.TypeIn(metastore.SegmentGroupType, metastore.AnalyzeTaskType), mock.Anything, mock.Anything).Return(metastore.ListResult{}, nil).Maybe()
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.CopySegmentJobType)).Return(nil).Maybe()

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

// savesSnapshot matches a kv catalog Update that saves a snapshot.
func savesSnapshot(_ context.Context, actions ...metastore.UpdateAction) bool {
	_, ok := mocks.SavedValue[*datapb.SnapshotInfo](actions)
	return ok
}

type snapshotPinTestCatalog struct {
	metastore.GenericCatalog
}

// TestUpdateJobStateAndReleaseRef_CatalogSaveErrorSkipsUnpin verifies that if
// persisting the terminal state fails, UnpinSnapshot is not called.
func TestUpdateJobStateAndReleaseRef_CatalogSaveErrorSkipsUnpin(t *testing.T) {
	catalog := &snapshotPinTestCatalog{}
	mockSave := mockey.Mock((*snapshotPinTestCatalog).Update).Return(errors.New("etcd write failed")).Build()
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

func newRestoreTestCatalog(t *testing.T, snap *datapb.SnapshotInfo) *kvdatacoord.Catalog {
	t.Helper()
	catalog := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "")
	require.NoError(t, catalog.Update(context.Background(), metastore.SaveSnapshot(snap)))
	return catalog
}

func reloadRestoreTestMetas(t *testing.T, catalog metastore.GenericCatalog) (*SnapshotMeta, copysegment.CopySegmentMeta) {
	t.Helper()
	ctx := context.Background()
	snapshots, err := NewSnapshotMeta(ctx, catalog, nil)
	require.NoError(t, err)
	t.Cleanup(snapshots.Close)
	jobs, err := copysegment.NewCopySegmentMeta(ctx, catalog, nil, nil, snapshots, nil)
	require.NoError(t, err)
	return snapshots, jobs
}

func runRestoreCheckerUntil(t *testing.T, snapshots *SnapshotMeta, jobs copysegment.CopySegmentMeta, ready func() bool) {
	t.Helper()
	checker := copysegment.NewCopySegmentChecker(context.Background(), nil, nil, nil, jobs).(*copysegment.Checker)
	checker.SnapshotSource = snapshots
	done := make(chan struct{})
	go func() {
		defer close(done)
		checker.Start()
	}()
	defer func() {
		checker.Close()
		<-done
	}()
	require.Eventually(t, ready, 5*time.Second, 50*time.Millisecond)
}

func TestRestoreTerminalStateHiddenUntilUnpinCompletes(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name             string
		internalState    datapb.CopySegmentJobState
		expectedExternal datapb.RestoreSnapshotState
		reason           string
		otherPin         bool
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
		{
			name:             "Completed with another active pin",
			internalState:    datapb.CopySegmentJobState_CopySegmentJobCompleted,
			expectedExternal: datapb.RestoreSnapshotState_RestoreSnapshotCompleted,
			otherPin:         true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			snap := &datapb.SnapshotInfo{
				Id:           500,
				CollectionId: 10,
				Name:         "snap_barrier",
				State:        datapb.SnapshotState_SnapshotStateCommitted,
			}
			catalog := &snapshotPinTestCatalog{GenericCatalog: newRestoreTestCatalog(t, snap)}
			snapMeta, copyMeta := reloadRestoreTestMetas(t, catalog)
			var otherPinID int64
			if tc.otherPin {
				var err error
				otherPinID, _, err = snapMeta.PinSnapshot(ctx, 10, "snap_barrier", 3600)
				require.NoError(t, err)
			}

			pinID, _, err := snapMeta.PinSnapshot(ctx, 10, "snap_barrier", 3600)
			require.NoError(t, err)
			require.Positive(t, pinID)

			jobID := int64(2001)
			require.NoError(t, copyMeta.AddJob(ctx, &copysegment.Job{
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
			}))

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

			before := time.Now().Truncate(time.Millisecond)
			func() {
				unpinStarted := make(chan struct{})
				release := make(chan struct{})
				blockUnpin := mockey.Mock((*snapshotPinTestCatalog).Update).To(
					func(c *snapshotPinTestCatalog, ctx context.Context, actions ...metastore.UpdateAction) error {
						if _, ok := mocks.SavedValue[*datapb.SnapshotInfo](actions); ok {
							close(unpinStarted)
							<-release
						}
						return c.GenericCatalog.Update(ctx, actions...)
					}).Build()
				defer blockUnpin.UnPatch()

				done := make(chan struct{})
				var transitionErr error
				go func() {
					defer close(done)
					transitionErr = copyMeta.UpdateJobStateAndReleaseRef(ctx, jobID, actions...)
				}()
				defer func() {
					close(release)
					<-done
					require.NoError(t, transitionErr)
				}()
				select {
				case <-unpinStarted:
				case <-done:
					t.Fatal("terminal transition returned without trying to unpin")
				case <-time.After(5 * time.Second):
					t.Fatal("timed out waiting for unpin")
				}

				assert.Equal(t, tc.internalState, copyMeta.GetJob(ctx, jobID).GetState())
				info, err := mgr.GetRestoreState(ctx, jobID)
				require.NoError(t, err)
				assert.Equal(t, datapb.RestoreSnapshotState_RestoreSnapshotExecuting, info.GetState())
				assert.Zero(t, info.GetTimeCost())
				assert.Empty(t, info.GetReason())

				listInfos, err := mgr.ListRestoreJobs(ctx, 20, 0)
				require.NoError(t, err)
				require.Len(t, listInfos, 1)
				assert.Equal(t, datapb.RestoreSnapshotState_RestoreSnapshotExecuting, listInfos[0].GetState())
				assert.Zero(t, listInfos[0].GetTimeCost())
				assert.Empty(t, listInfos[0].GetReason())
			}()

			info, err := mgr.GetRestoreState(ctx, jobID)
			require.NoError(t, err)
			assert.Equal(t, tc.expectedExternal, info.GetState())
			assert.Equal(t, uint64(1000), info.GetTimeCost())
			assert.Equal(t, tc.reason, info.GetReason())
			retention := Params.DataCoordCfg.CopySegmentTaskRetention.GetAsDuration(time.Second)
			assert.WithinRange(t, tsoutil.PhysicalTime(copyMeta.GetJob(ctx, jobID).GetCleanupTs()),
				before.Add(retention), time.Now().Add(retention))

			hasPins, err := snapMeta.HasActivePins(ctx, 10, "snap_barrier")
			require.NoError(t, err)
			assert.Equal(t, tc.otherPin, hasPins)
			if tc.otherPin {
				require.ErrorIs(t, snapMeta.DropSnapshot(ctx, 10, "snap_barrier"), merr.ErrSnapshotPinned)
				_, _, remaining, err := snapMeta.UnpinSnapshot(ctx, otherPinID)
				require.NoError(t, err)
				require.Zero(t, remaining)
			}

			mockWriterDrop := mockey.Mock((*snapshotstorage.SnapshotWriter).Drop).Return(nil).Build()
			defer mockWriterDrop.UnPatch()
			require.NoError(t, snapMeta.DropSnapshot(ctx, 10, "snap_barrier"))
			remaining, err := metastore.ListValues[*datapb.SnapshotInfo](ctx, catalog, metastore.SnapshotType, nil)
			require.NoError(t, err)
			assert.Empty(t, remaining)
		})
	}
}

func TestRestoreCheckerCompensatesUnpinAfterFailureOrRestart(t *testing.T) {
	t.Run("expiring pin", func(t *testing.T) {
		testRestoreCheckerAfterRestart(t, false)
	})
	t.Run("permanent durable restore pin", func(t *testing.T) {
		testRestoreCheckerAfterRestart(t, true)
	})
}

func testRestoreCheckerAfterRestart(t *testing.T, durable bool) {
	t.Helper()
	ctx := context.Background()
	const jobID, pinID = 2002, 303
	snap := &datapb.SnapshotInfo{
		Id:           501,
		CollectionId: 11,
		Name:         "snap_retry",
		State:        datapb.SnapshotState_SnapshotStateCommitted,
		PinIds:       []int64{pinID},
	}
	if !durable {
		snap.PinExpireAtMs = map[int64]int64{pinID: time.Now().Add(time.Hour).UnixMilli()}
	}
	catalog := newRestoreTestCatalog(t, snap)
	require.NoError(t, catalog.Update(ctx, metastore.SaveCopySegmentJob(&datapb.CopySegmentJob{
		JobId:              jobID,
		CollectionId:       21,
		SourceCollectionId: snap.GetCollectionId(),
		SnapshotName:       snap.GetName(),
		State:              datapb.CopySegmentJobState_CopySegmentJobExecuting,
		PinId:              pinID,
		CreatesCollection:  durable,
	})))
	snapshots, jobs := reloadRestoreTestMetas(t, catalog)
	failUnpin := mockey.Mock((*kvdatacoord.Catalog).Update).When(savesSnapshot).
		Return(errors.New("transient etcd error")).Build()
	err := jobs.UpdateJobStateAndReleaseRef(ctx, jobID, copysegment.UpdateCopyJobState(datapb.CopySegmentJobState_CopySegmentJobCompleted))
	failUnpin.UnPatch()
	require.NoError(t, err)
	initialDeadline := jobs.GetJob(ctx, jobID).GetCleanupTs()
	snapshots.Close()

	// Rebuild both the job and the pin reverse index from the persisted records.
	snapshots, jobs = reloadRestoreTestMetas(t, catalog)
	require.True(t, snapshots.IsPinActive(pinID))
	require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobCompleted, jobs.GetJob(ctx, jobID).GetState())
	require.Equal(t, initialDeadline, jobs.GetJob(ctx, jobID).GetCleanupTs())
	mgr := &Manager{snapshotMeta: snapshots, copySegmentMeta: jobs}
	info, err := mgr.GetRestoreState(ctx, jobID)
	require.NoError(t, err)
	require.Equal(t, datapb.RestoreSnapshotState_RestoreSnapshotExecuting, info.GetState())

	before := time.Now().Truncate(time.Millisecond)
	runRestoreCheckerUntil(t, snapshots, jobs, func() bool { return !snapshots.IsPinActive(pinID) })

	retention := Params.DataCoordCfg.CopySegmentTaskRetention.GetAsDuration(time.Second)
	persisted, err := metastore.ListValues[*datapb.CopySegmentJob](ctx, catalog, metastore.CopySegmentJobType, nil)
	require.NoError(t, err)
	require.Len(t, persisted, 1)
	assert.Less(t, persisted[0].GetCleanupTs(), initialDeadline)
	assert.WithinRange(t, tsoutil.PhysicalTime(persisted[0].GetCleanupTs()), before.Add(retention), time.Now().Add(retention))
	info, err = mgr.GetRestoreState(ctx, jobID)
	require.NoError(t, err)
	assert.Equal(t, datapb.RestoreSnapshotState_RestoreSnapshotCompleted, info.GetState())
}

// TestRestoreCheckerGCsJobWithExpiredPinWhenSaveSnapshotFails verifies that an
// expired snapshot pin whose UnpinSnapshot PUT keeps failing (e.g. etcd NOSPACE)
// does not block DELETE-based GC of elapsed copy-segment jobs and tasks.
func TestRestoreCheckerGCsJobWithExpiredPinWhenSaveSnapshotFails(t *testing.T) {
	ctx := context.Background()
	snap := &datapb.SnapshotInfo{
		Id:            502,
		CollectionId:  12,
		Name:          "snap_expired_nospace",
		State:         datapb.SnapshotState_SnapshotStateCommitted,
		PinIds:        []int64{404},
		PinExpireAtMs: map[int64]int64{404: time.Now().Add(-time.Minute).UnixMilli()},
	}
	catalog := newRestoreTestCatalog(t, snap)
	const jobID = 2003
	require.NoError(t, catalog.Update(ctx, metastore.SaveCopySegmentJob(&datapb.CopySegmentJob{
		JobId:              jobID,
		CollectionId:       22,
		SourceCollectionId: snap.GetCollectionId(),
		SnapshotName:       snap.GetName(),
		State:              datapb.CopySegmentJobState_CopySegmentJobCompleted,
		PinId:              404,
		CleanupTs:          tsoutil.ComposeTSByTime(time.Now().Add(-time.Hour)),
	})))
	require.NoError(t, catalog.Update(ctx, metastore.SaveCopySegmentTask(&datapb.CopySegmentTask{
		TaskId:       3001,
		JobId:        jobID,
		CollectionId: 22,
		NodeId:       meta.NullNodeID,
		State:        datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
	})))
	snapMeta, copyMeta := reloadRestoreTestMetas(t, catalog)
	require.False(t, snapMeta.IsPinActive(404))
	saveSnapshot := mockey.Mock((*kvdatacoord.Catalog).Update).When(savesSnapshot).
		Return(errors.New("etcdserver: mvcc: database space exceeded")).Build()
	defer saveSnapshot.UnPatch()
	runRestoreCheckerUntil(t, snapMeta, copyMeta, func() bool { return copyMeta.GetJob(ctx, jobID) == nil })

	assert.Positive(t, saveSnapshot.MockTimes())
	jobs, err := metastore.ListValues[*datapb.CopySegmentJob](ctx, catalog, metastore.CopySegmentJobType, nil)
	require.NoError(t, err)
	assert.Empty(t, jobs)
	tasks, err := metastore.ListValues[*datapb.CopySegmentTask](ctx, catalog, metastore.CopySegmentTaskType, nil)
	require.NoError(t, err)
	assert.Empty(t, tasks)
}

func TestRestoreDelayedUnpinPreservesTerminalVisibilityBeforeGC(t *testing.T) {
	ctx := context.Background()
	const legacyJobID, newJobID = 2004, 2005
	const legacyPinID, newPinID = 505, 506
	now := time.Now()
	retention := Params.DataCoordCfg.CopySegmentTaskRetention.GetAsDuration(time.Second)
	pinTTL := Params.DataCoordCfg.SnapshotRestorePinTTLSeconds.GetAsDuration(time.Second)
	snap := &datapb.SnapshotInfo{
		Id:            503,
		CollectionId:  13,
		Name:          "snap_visibility",
		State:         datapb.SnapshotState_SnapshotStateCommitted,
		PinIds:        []int64{legacyPinID, newPinID},
		PinExpireAtMs: map[int64]int64{legacyPinID: now.Add(time.Hour).UnixMilli(), newPinID: now.Add(time.Hour).UnixMilli()},
	}
	catalog := newRestoreTestCatalog(t, snap)
	// Older DataCoords started retention at the terminal transition, even with an active pin.
	completedAt := now.Add(-retention - time.Hour)
	legacy := &datapb.CopySegmentJob{
		JobId:              legacyJobID,
		PinId:              legacyPinID,
		CollectionId:       23,
		SourceCollectionId: snap.GetCollectionId(),
		SnapshotName:       snap.GetName(),
		State:              datapb.CopySegmentJobState_CopySegmentJobFailed,
		Reason:             "legacy copy failed",
		StartTs:            uint64(completedAt.Add(-2 * time.Second).UnixNano()),
		CompleteTs:         uint64(completedAt.UnixNano()),
		CleanupTs:          tsoutil.ComposeTSByTime(completedAt.Add(retention)),
	}
	require.NoError(t, catalog.Update(ctx, metastore.SaveCopySegmentJob(legacy)))
	require.NoError(t, catalog.Update(ctx, metastore.SaveCopySegmentJob(&datapb.CopySegmentJob{
		JobId:              newJobID,
		PinId:              newPinID,
		CollectionId:       23,
		SourceCollectionId: snap.GetCollectionId(),
		SnapshotName:       snap.GetName(),
		State:              datapb.CopySegmentJobState_CopySegmentJobExecuting,
		StartTs:            1_000_000_000,
	})))
	snapshots, jobs := reloadRestoreTestMetas(t, catalog)
	mgr := &Manager{snapshotMeta: snapshots, copySegmentMeta: jobs}
	info, err := mgr.GetRestoreState(ctx, legacyJobID)
	require.NoError(t, err)
	require.Equal(t, datapb.RestoreSnapshotState_RestoreSnapshotExecuting, info.GetState())

	// Fail only the new job's post-unpin write. Its terminal transition still reaches the real catalog.
	failTighten := mockey.Mock((*kvdatacoord.Catalog).Update).When(
		func(_ *kvdatacoord.Catalog, _ context.Context, actions ...metastore.UpdateAction) bool {
			job, ok := mocks.SavedValue[*datapb.CopySegmentJob](actions)
			return ok && job.GetJobId() == newJobID && !snapshots.IsPinActive(newPinID)
		}).Return(errors.New("transient catalog error")).Build()
	before := time.Now().Truncate(time.Millisecond)
	err = jobs.UpdateJobStateAndReleaseRef(ctx, newJobID,
		copysegment.UpdateCopyJobState(datapb.CopySegmentJobState_CopySegmentJobFailed),
		copysegment.UpdateCopyJobReason("new copy failed"), copysegment.UpdateCopyJobCompleteTs(3_000_000_000))
	assert.Equal(t, 1, failTighten.MockTimes())
	failTighten.UnPatch()
	require.NoError(t, err)
	require.False(t, snapshots.IsPinActive(newPinID))
	initialDeadline := jobs.GetJob(ctx, newJobID).GetCleanupTs()
	require.WithinRange(t, tsoutil.PhysicalTime(initialDeadline), before.Add(pinTTL+retention), time.Now().Add(pinTTL+retention))

	// Both jobs go through a complete checker tick. Only the legacy pin needs compensation.
	before = time.Now().Truncate(time.Millisecond)
	runRestoreCheckerUntil(t, snapshots, jobs, func() bool { return !snapshots.IsPinActive(legacyPinID) })

	// A fresh catalog reload also verifies that neither job was deleted or extended only in memory.
	snapshots, jobs = reloadRestoreTestMetas(t, catalog)
	mgr = &Manager{snapshotMeta: snapshots, copySegmentMeta: jobs}
	legacyJob := jobs.GetJob(ctx, legacyJobID)
	require.NotNil(t, legacyJob)
	require.WithinRange(t, tsoutil.PhysicalTime(legacyJob.GetCleanupTs()), before.Add(retention), time.Now().Add(retention))
	newJob := jobs.GetJob(ctx, newJobID)
	require.NotNil(t, newJob)
	assert.Equal(t, initialDeadline, newJob.GetCleanupTs())
	for _, tc := range []struct {
		id     int64
		reason string
	}{{legacyJobID, "legacy copy failed"}, {newJobID, "new copy failed"}} {
		info, err := mgr.GetRestoreState(ctx, tc.id)
		require.NoError(t, err)
		assert.Equal(t, datapb.RestoreSnapshotState_RestoreSnapshotFailed, info.GetState())
		assert.Equal(t, tc.reason, info.GetReason())
		assert.Equal(t, uint64(2000), info.GetTimeCost())
	}
}
