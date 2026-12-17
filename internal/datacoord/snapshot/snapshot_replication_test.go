// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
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
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/datacoord/copysegment"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metastore"
	kvdatacoord "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestReplicatedSnapshotIdentityAndReadiness(t *testing.T) {
	mockey.PatchConvey("stable identity and restore completion fence", t, func() {
		m := NewReplicaSnapshotTestMeta(t)
		collections := meta.NewMetaWithCollections(&meta.CollectionInfo{ID: 100, State: etcdpb.CollectionState_CollectionRestoring})
		allocated := mockey.Mock((*restoreAllocatorTarget).AllocID).Return(int64(0), merr.ErrServiceInternal).Build()
		generated := mockey.Mock((*restoreHandlerTarget).GenSnapshot).To(func(_ *restoreHandlerTarget, _ context.Context, _ int64, positions []*msgpb.MsgPosition) (*snapshotstorage.SnapshotData, error) {
			require.EqualValues(t, 22, positions[0].GetTimestamp())
			return ReplicaSnapshotTestData(), nil
		}).Build()
		sm := NewSnapshotManager(collections, m, nil, &restoreAllocatorTarget{}, &restoreHandlerTarget{}, nil, nil, nil)
		positions := []*msgpb.MsgPosition{{ChannelName: "secondary_100v0", Timestamp: 22}}
		for range 2 {
			_, err := sm.CreateSnapshotWithID(t.Context(), 100, "snapshot", "", 0, positions, 9001, nil, true)
			require.ErrorIs(t, err, merr.ErrServiceNotReady)
		}
		require.Zero(t, generated.Times(), "pending Restore data must not be omitted from a new snapshot")
		collections.AddCollection(&meta.CollectionInfo{ID: 100, State: etcdpb.CollectionState_CollectionCreated})
		for _, replicable := range []bool{true, true, false} {
			id, err := sm.CreateSnapshotWithID(t.Context(), 100, "snapshot", "", 0, positions, 9001, nil, replicable)
			require.NoError(t, err)
			require.EqualValues(t, 9001, id)
		}
		require.Zero(t, allocated.Times())
		require.Equal(t, 1, generated.Times(), "replay must reuse the committed snapshot")
		persisted, err := metastore.ListValues[*datapb.SnapshotInfo](t.Context(), m.catalog, metastore.SnapshotType, nil)
		require.NoError(t, err)
		require.Len(t, persisted, 1)
		require.EqualValues(t, 9001, persisted[0].GetId())
		require.True(t, persisted[0].GetReplicable(), "replay preserves the original generation flag")
		require.Equal(t, datapb.SnapshotState_SnapshotStateCommitted, persisted[0].GetState())
		_, err = sm.CreateSnapshotWithID(t.Context(), 100, "snapshot", "", 0, positions, 9002, nil, true)
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
	})
}

func TestReplicatedSnapshotTransientAdmissionErrors(t *testing.T) {
	mockey.PatchConvey("lookup and collection readiness failures remain retriable", t, func() {
		sm := NewSnapshotManager(meta.NewMetaWithCollections(), NewReplicaSnapshotTestMeta(t), nil, nil, nil, nil, nil, nil)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, err := sm.CreateSnapshotWithID(ctx, 100, "snapshot", "", 0, nil, 9001, nil, true)
		require.ErrorIs(t, err, context.Canceled)
		lookup := mockey.Mock((*SnapshotMeta).GetSnapshot).Return(nil, merr.ErrServiceUnavailable).Build()
		_, err = sm.CreateSnapshotWithID(t.Context(), 100, "snapshot", "", 0, nil, 9001, nil, true)
		require.ErrorIs(t, err, merr.ErrServiceUnavailable)
		lookup.UnPatch()
		_, err = sm.CreateSnapshotWithID(t.Context(), 100, "snapshot", "", 0, nil, 9001, nil, true)
		require.ErrorIs(t, err, merr.ErrServiceNotReady)
	})
}

func TestReplicatedRestorePinPersistence(t *testing.T) {
	for _, existing := range []bool{false, true} {
		t.Run(map[bool]string{false: "secondary", true: "existing expiring pin"}[existing], func(t *testing.T) {
			m := NewReplicaSnapshotTestMeta(t)
			data := ReplicaSnapshotTestData()
			if existing {
				data.SnapshotInfo.PinIds = []int64{77}
				data.SnapshotInfo.PinExpireAtMs = map[int64]int64{77: time.Now().Add(time.Hour).UnixMilli()}
			}
			require.NoError(t, m.SaveSnapshot(t.Context(), data))
			for range 3 {
				active, err := m.ensureRestorePin(t.Context(), 100, "snapshot", 77)
				require.NoError(t, err)
				require.Equal(t, 1, active)
			}
			persisted, err := metastore.ListValues[*datapb.SnapshotInfo](t.Context(), m.catalog, metastore.SnapshotType, nil)
			require.NoError(t, err)
			require.Equal(t, []int64{77}, persisted[0].GetPinIds())
			require.Empty(t, persisted[0].GetPinExpireAtMs())
			recovered := NewReplicaSnapshotTestMeta(t)
			recovered.catalog = m.catalog
			require.NoError(t, recovered.reload(t.Context()))
			require.ErrorIs(t, recovered.DropSnapshot(t.Context(), 100, "snapshot"), merr.ErrSnapshotPinned)
			_, _, active, err := recovered.UnpinSnapshot(t.Context(), 77)
			require.NoError(t, err)
			require.Zero(t, active)
			pinned, err := recovered.HasActivePins(t.Context(), 100, "snapshot")
			require.NoError(t, err)
			require.False(t, pinned)
		})
	}
}

func TestReplicatedRestorePinSaveFailure(t *testing.T) {
	mockey.PatchConvey("failed persistence cannot publish or lose a pin", t, func() {
		m := NewReplicaSnapshotTestMeta(t)
		require.NoError(t, m.SaveSnapshot(t.Context(), ReplicaSnapshotTestData()))
		patch := mockey.Mock((*kvdatacoord.Catalog).Update).When(savesSnapshot).Return(merr.ErrServiceUnavailable).Build()
		_, err := m.ensureRestorePin(t.Context(), 100, "snapshot", 77)
		require.ErrorIs(t, err, merr.ErrServiceUnavailable)
		pinned, err := m.HasActivePins(t.Context(), 100, "snapshot")
		require.NoError(t, err)
		require.False(t, pinned)
		patch.UnPatch()
		active, err := m.ensureRestorePin(t.Context(), 100, "snapshot", 77)
		require.NoError(t, err)
		require.Equal(t, 1, active)
	})
}

func TestReplicatedRestoreReplayDoesNotRepin(t *testing.T) {
	mockey.PatchConvey("job admission owns the pin exactly once", t, func() {
		copies, _ := newRestoreCopyTestMeta(t, copysegment.CreateTestCopyTask(100, 2).(*copysegment.Task))
		require.NoError(t, copies.AddJob(t.Context(), &copysegment.Job{CopySegmentJob: &datapb.CopySegmentJob{
			JobId: 100, CollectionId: 200, PinId: 77, CreatesCollection: true,
			State: datapb.CopySegmentJobState_CopySegmentJobCompleted,
		}}))
		pin := mockey.Mock((*SnapshotMeta).ensureRestorePin).Return(1, nil).Build()
		sm := &Manager{copySegmentMeta: copies, snapshotMeta: NewReplicaSnapshotTestMeta(t)}
		id, err := sm.restoreData(t.Context(), 100, "snapshot", "", 200, 100, 77, false, "", "",
			&restorePublication{createsCollection: true, replicated: true})
		require.NoError(t, err)
		require.EqualValues(t, 100, id)
		require.Zero(t, pin.Times(), "completed replay must not recreate a released source pin")
	})
}

func TestReplicatedRestorePinsBeforeJobAdmission(t *testing.T) {
	mockey.PatchConvey("retain source protection across job persistence retries", t, func() {
		m := NewReplicaSnapshotTestMeta(t)
		require.NoError(t, m.SaveSnapshot(t.Context(), ReplicaSnapshotTestData()))
		copies, _ := newRestoreCopyTestMeta(t, copysegment.CreateTestCopyTask(100, 2).(*copysegment.Task))
		mockey.Mock((*Manager).buildPartitionMapping).Return(map[int64]int64{10: 20}, nil).Build()
		mockey.Mock((*Manager).buildChannelMapping).Return(map[string]string{"source": "target"}, nil).Build()
		attempts := 0
		mockey.Mock((*Manager).createRestoreJob).To(func(_ *Manager, ctx context.Context,
			collectionID int64, _ map[string]string, _ map[int64]int64, _ *snapshotstorage.SnapshotData,
			jobID, pinID int64, _ bool, _, _, _ string, _ ...*restorePublication,
		) error {
			info, err := m.GetSnapshot(ctx, 100, "snapshot")
			require.NoError(t, err)
			require.Equal(t, []int64{77}, info.GetPinIds(), "pin is durable before job admission")
			attempts++
			if attempts == 1 {
				return merr.ErrServiceUnavailable
			}
			return copies.AddJob(ctx, &copysegment.Job{CopySegmentJob: &datapb.CopySegmentJob{
				JobId: jobID, CollectionId: collectionID, PinId: pinID, CreatesCollection: true,
				State: datapb.CopySegmentJobState_CopySegmentJobPending,
			}})
		}).Build()
		sm := &Manager{snapshotMeta: m, copySegmentMeta: copies}
		apply := func() (int64, error) {
			return sm.restoreData(t.Context(), 100, "snapshot", "", 200, 100, 77, false, "", "",
				&restorePublication{createsCollection: true, replicated: true})
		}
		_, err := apply()
		require.ErrorIs(t, err, merr.ErrServiceUnavailable)
		require.Nil(t, copies.GetJob(t.Context(), 100))
		for range 2 {
			id, err := apply()
			require.NoError(t, err)
			require.EqualValues(t, 100, id)
		}
		require.Equal(t, 2, attempts, "existing job replay must skip re-admission")
	})
}

func TestReplicatedRestorePinFailureDefersJobAdmission(t *testing.T) {
	mockey.PatchConvey("a transient pin failure must be retried before creating a job", t, func() {
		copies, _ := newRestoreCopyTestMeta(t, copysegment.CreateTestCopyTask(100, 2).(*copysegment.Task))
		sm := &Manager{snapshotMeta: NewReplicaSnapshotTestMeta(t), copySegmentMeta: copies}
		mockey.Mock((*SnapshotMeta).ensureRestorePin).Return(0, merr.ErrServiceUnavailable).Build()
		_, err := sm.restoreData(t.Context(), 100, "snapshot", "", 200, 100, 77, false, "", "",
			&restorePublication{createsCollection: true, replicated: true})
		require.ErrorIs(t, err, merr.ErrServiceUnavailable)
		require.Nil(t, copies.GetJob(t.Context(), 100))
	})
}

func TestReplicatedRestorePinMissingAndDeleting(t *testing.T) {
	m := NewReplicaSnapshotTestMeta(t)
	_, err := m.ensureRestorePin(t.Context(), 100, "snapshot", 77)
	require.ErrorIs(t, err, merr.ErrSnapshotNotFound)
	info := ReplicaSnapshotTestData().SnapshotInfo
	info.State = datapb.SnapshotState_SnapshotStateDeleting
	m.SnapshotID2Info.Insert(info.GetId(), info)
	m.addToSecondaryIndexes(info)
	_, err = m.ensureRestorePin(t.Context(), 100, "snapshot", 77)
	require.ErrorIs(t, err, merr.ErrSnapshotNotFound)
}
