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

package datacoord

import (
	"context"
	"fmt"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/copysegment"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/snapshot"
	"github.com/milvus-io/milvus/internal/metastore"
	kvdatacoord "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/rootcoord"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestSnapshotGenerationDropProducer(t *testing.T) {
	mockey.PatchConvey("broadcast carries the identity resolved under the name lock", t, func() {
		lookups := 0
		mockey.Mock((*snapshot.Manager).GetSnapshot).To(func(_ *snapshot.Manager, _ context.Context, _ int64, _ string) (*datapb.SnapshotInfo, error) {
			lookups++
			return &datapb.SnapshotInfo{Id: 9000 + int64(lookups)}, nil
		}).Build()
		mockey.Mock((*embeddedHandler).GetCollection).Return(&meta.CollectionInfo{
			ID: 100, DatabaseName: "default", Schema: &schemapb.CollectionSchema{Name: "source"},
		}, nil).Build()
		mockey.Mock((*snapshot.Manager).HasActivePins).Return(false, nil).Build()
		mockey.Mock(broadcast.StartBroadcastWithResourceKeys).Return(&meta.CaptureBroadcastAPI{}, nil).Build()
		mockey.Mock((*meta.CaptureBroadcastAPI).Broadcast).To(func(_ *meta.CaptureBroadcastAPI, _ context.Context, msg message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
			header := message.MustAsBroadcastDropSnapshotMessageV2(msg).Header()
			require.EqualValues(t, 9002, header.GetSnapshotId())
			return &types.BroadcastAppendResult{}, nil
		}).Build()
		server := &Server{handler: &embeddedHandler{}, snapshotManager: newSnapshotManagerForRestoreTest(nil, nil, nil, nil, nil, nil, nil, nil, nil)}
		server.stateCode.Store(commonpb.StateCode_Healthy)
		status, err := server.DropSnapshot(t.Context(), &datapb.DropSnapshotRequest{CollectionId: 100, Name: "snapshot"})
		require.NoError(t, err)
		require.NoError(t, merr.Error(status))
		require.Equal(t, 2, lookups)
	})
}

func snapshotGenerationDropResult(id int64) message.BroadcastResultDropSnapshotMessageV2 {
	msg := message.NewDropSnapshotMessageBuilderV2().WithHeader(&message.DropSnapshotMessageHeader{
		SnapshotId: id, CollectionId: 100, Name: "snapshot",
	}).WithBody(&message.DropSnapshotMessageBody{}).WithControlChannelBroadcast().MustBuildBroadcast()
	return message.BroadcastResultDropSnapshotMessageV2{Message: message.MustAsBroadcastDropSnapshotMessageV2(msg)}
}

func TestSnapshotGenerationDropReplay(t *testing.T) {
	m := snapshot.NewReplicaSnapshotTestMeta(t)
	data := snapshot.ReplicaSnapshotTestData()
	require.NoError(t, m.SaveSnapshot(t.Context(), data))
	cb := newDDLCallbacks(&Server{snapshotManager: newSnapshotManagerForRestoreTest(nil, m, nil, nil, nil, nil, nil, nil, nil)})
	old := snapshotGenerationDropResult(9001)
	require.NoError(t, cb.DropSnapshotV2AckCallback(t.Context(), old))
	require.NoError(t, cb.DropSnapshotV2AckCallback(t.Context(), old), "missing generation must not block DDL")
	data.SnapshotInfo.Id = 9002
	require.NoError(t, m.SaveSnapshot(t.Context(), data))
	require.NoError(t, cb.DropSnapshotV2AckCallback(t.Context(), old), "replay must not drop the new namesake")
	info, err := m.GetSnapshot(t.Context(), 100, "snapshot")
	require.NoError(t, err)
	require.EqualValues(t, 9002, info.GetId())
	require.NoError(t, cb.DropSnapshotV2AckCallback(t.Context(), snapshotGenerationDropResult(9002)))
	_, err = m.GetSnapshot(t.Context(), 100, "snapshot")
	require.ErrorIs(t, err, merr.ErrSnapshotNotFound)
}

func TestSnapshotGenerationDropRetry(t *testing.T) {
	mockey.PatchConvey("only a missing identity is ignored", t, func() {
		m := snapshot.NewReplicaSnapshotTestMeta(t)
		require.NoError(t, m.SaveSnapshot(t.Context(), snapshot.ReplicaSnapshotTestData()))
		cb := newDDLCallbacks(&Server{snapshotManager: newSnapshotManagerForRestoreTest(nil, m, nil, nil, nil, nil, nil, nil, nil)})
		_, err := snapshot.EnsureRestorePinByIDForTest(m, t.Context(), 100, "snapshot", 77, 9001)
		require.NoError(t, err)
		require.ErrorIs(t, cb.DropSnapshotV2AckCallback(t.Context(), snapshotGenerationDropResult(9001)), merr.ErrSnapshotPinned)
		_, _, _, err = m.UnpinSnapshot(t.Context(), 77)
		require.NoError(t, err)
		patch := mockey.Mock((*kvdatacoord.Catalog).Update).When(func(_ context.Context, actions ...metastore.UpdateAction) bool {
			_, ok := actions[0].Entry.(*datapb.SnapshotInfo)
			return ok && actions[0].Type != metastore.ActionDelete
		}).Return(merr.ErrServiceUnavailable).Build()
		require.ErrorIs(t, cb.DropSnapshotV2AckCallback(t.Context(), snapshotGenerationDropResult(9001)), merr.ErrServiceUnavailable)
		patch.UnPatch()
		require.NoError(t, cb.DropSnapshotV2AckCallback(t.Context(), snapshotGenerationDropResult(9001)))
	})
}

func snapshotGenerationRestoreResult(id int64, createsCollection bool) message.BroadcastResultRestoreSnapshotMessageV2 {
	body := &message.RestoreSnapshotMessageBody{}
	if createsCollection {
		body.Collection = &message.CreateCollectionRequest{CollectionID: 200}
	}
	msg := message.NewRestoreSnapshotMessageBuilderV2().WithHeader(&message.RestoreSnapshotMessageHeader{
		SnapshotId: id, SnapshotName: "snapshot", SourceCollectionId: 100, CollectionId: 200, JobId: 101, PinId: 77,
	}).WithBody(body).WithControlChannelBroadcast().MustBuildBroadcast()
	return message.BroadcastResultRestoreSnapshotMessageV2{Message: message.MustAsBroadcastRestoreSnapshotMessageV2(msg)}
}

func TestSnapshotGenerationRestoreMissing(t *testing.T) {
	for _, createsCollection := range []bool{false, true} {
		for _, namesake := range []bool{false, true} {
			t.Run(fmt.Sprintf("creates_collection=%t/namesake=%t", createsCollection, namesake), func(t *testing.T) {
				mockey.PatchConvey("missing source must not restore a reused name or block DDL", t, func() {
					m := snapshot.NewReplicaSnapshotTestMeta(t)
					if namesake {
						data := snapshot.ReplicaSnapshotTestData()
						data.SnapshotInfo.Id = 9002
						require.NoError(t, m.SaveSnapshot(t.Context(), data))
					}
					copies, _ := copysegment.NewCopySegmentTaskTestMeta(t, copysegment.CreateTestCopyTask(101, 2).(*copysegment.Task))
					apply := mockey.Mock((*rootcoord.Core).ApplyRestoreCollection).Return(nil).Build()
					abort := mockey.Mock((*rootcoord.Core).AbortRestoreCollection).Return(nil).Build()
					readByName := mockey.Mock((*snapshot.Manager).ReadSnapshotData).Return(nil, merr.ErrServiceInternal).Build()
					sm := newSnapshotManagerForRestoreTest(nil, m, copies, nil, nil, nil, nil, nil, &rootcoord.Core{})
					cb := newDDLCallbacks(&Server{snapshotManager: sm})
					result := snapshotGenerationRestoreResult(9001, createsCollection)
					for range 2 {
						require.NoError(t, cb.RestoreSnapshotV2AckCallback(t.Context(), result))
					}
					job := copies.GetJob(t.Context(), 101)
					require.NotNil(t, job)
					require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobFailed, job.GetState())
					require.EqualValues(t, 9001, job.GetSnapshotId())
					require.Empty(t, job.GetIdMappings())
					require.Zero(t, readByName.Times())
					if createsCollection {
						require.Equal(t, 1, apply.Times())
						require.Equal(t, 2, abort.Times())
					} else {
						require.Zero(t, apply.Times()+abort.Times())
					}
					if namesake {
						info, err := m.GetSnapshot(t.Context(), 100, "snapshot")
						require.NoError(t, err)
						require.Empty(t, info.GetPinIds())
					}
				})
			})
		}
	}
}

func TestSnapshotGenerationRestoreTransientRead(t *testing.T) {
	mockey.PatchConvey("a storage outage is retried instead of ignored", t, func() {
		copies, _ := copysegment.NewCopySegmentTaskTestMeta(t, copysegment.CreateTestCopyTask(101, 2).(*copysegment.Task))
		sm := newSnapshotManagerForRestoreTest(nil, snapshot.NewReplicaSnapshotTestMeta(t), copies, nil, nil, nil, nil, nil, nil)
		mockey.Mock((*snapshot.SnapshotMeta).ReadSnapshotDataByID).Return(nil, merr.ErrServiceUnavailable).Build()
		cb := newDDLCallbacks(&Server{snapshotManager: sm})
		require.ErrorIs(t, cb.RestoreSnapshotV2AckCallback(t.Context(), snapshotGenerationRestoreResult(9001, false)), merr.ErrServiceUnavailable)
		require.Nil(t, copies.GetJob(t.Context(), 101))
	})
}
