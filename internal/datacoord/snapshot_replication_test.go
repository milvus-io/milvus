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

package datacoord

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/datacoord/ddl"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/snapshot"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/replicateutil"
)

func TestSnapshotRestoreReplicationRoleWiring(t *testing.T) {
	s := newTestServer(t)
	defer closeTestServer(t, s)
	sm := s.snapshotManager.(*snapshot.Manager)
	role := mockey.Mock(ddl.GetReplicationRole).Return(replicateutil.RolePrimary, true, nil).Build()
	defer role.UnPatch()
	replicating, err := sm.IsReplicatingCluster(t.Context())
	require.NoError(t, err)
	require.True(t, replicating)
	role.Return(replicateutil.RolePrimary, false, merr.ErrServiceUnavailable)
	_, err = sm.IsReplicatingCluster(t.Context())
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
}

func TestReplicatedSnapshotCallbackUsesLocalCutsAndPrimaryID(t *testing.T) {
	for _, role := range []string{"primary", "secondary"} {
		t.Run(role, func(t *testing.T) {
			mockey.PatchConvey("each receiver keeps its own WAL cuts", t, func() {
				channel := role + "_100v0"
				cut := uint64(22)
				if role == "secondary" {
					cut = 44
				}
				allocated := mockey.Mock((*restoreAllocatorTarget).AllocID).Return(int64(0), merr.ErrServiceInternal).Build()
				generated := mockey.Mock((*embeddedHandler).GenSnapshot).To(func(_ *embeddedHandler, _ context.Context, _ int64, positions []*msgpb.MsgPosition) (*snapshotstorage.SnapshotData, error) {
					require.Len(t, positions, 1, "CChannel must not enter the snapshot cut")
					require.Equal(t, channel, positions[0].GetChannelName())
					require.Equal(t, cut, positions[0].GetTimestamp())
					return snapshot.ReplicaSnapshotTestData(), nil
				}).Build()
				sm := newSnapshotManagerForRestoreTest(meta.NewMetaWithCollections(&meta.CollectionInfo{ID: 100}), snapshot.NewReplicaSnapshotTestMeta(t), nil, &restoreAllocatorTarget{}, &embeddedHandler{}, &restoreBrokerTarget{}, nil, nil, nil)
				cb := newDDLCallbacks(&Server{snapshotManager: sm})
				bc := message.NewCreateSnapshotMessageBuilderV2().WithHeader(&message.CreateSnapshotMessageHeader{
					SnapshotId: 9001, CollectionId: 100, Name: "snapshot",
				}).WithBody(&message.CreateSnapshotMessageBody{}).WithBroadcast([]string{channel}).MustBuildBroadcast()
				result := message.BroadcastResultCreateSnapshotMessageV2{Message: message.MustAsBroadcastCreateSnapshotMessageV2(bc), Results: map[string]*message.AppendResult{
					channel:                          {TimeTick: cut, LastConfirmedMessageID: rmq.NewRmqID(10)},
					funcutil.GetControlChannel(role): {TimeTick: 999, LastConfirmedMessageID: rmq.NewRmqID(20)},
				}}
				for range 2 {
					require.NoError(t, cb.CreateSnapshotV2AckCallback(t.Context(), result))
				}
				info, err := sm.GetSnapshot(t.Context(), 100, "snapshot")
				require.NoError(t, err)
				require.EqualValues(t, 9001, info.GetId())
				require.True(t, info.GetReplicable())
				require.Zero(t, allocated.Times())
				require.Equal(t, 1, generated.Times())
			})
		})
	}
}
