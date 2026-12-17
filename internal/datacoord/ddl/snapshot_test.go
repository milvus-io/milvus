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

package ddl

import (
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/snapshot"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
)

type (
	snapshotHandler   struct{ meta.Handler }
	snapshotAllocator struct{ allocator.Allocator }
)

func TestCreateSnapshotReplicationProvenance(t *testing.T) {
	for _, tc := range []struct {
		name              string
		id                int64
		local, replicable bool
	}{
		{"replicable", 9001, false, true},
		{"historical unreplicable", 9001, true, false},
		{"legacy ID allocation", 0, false, false},
		{"legacy local", 0, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mockey.PatchConvey("catalog and object metadata record the same generation", t, func() {
				ctx := t.Context()
				source := snapshot.NewReplicaSnapshotTestMeta(t)
				sm := snapshot.NewSnapshotManager(meta.NewMetaWithCollections(&meta.CollectionInfo{ID: 100}),
					source, nil, &snapshotAllocator{}, &snapshotHandler{}, nil, nil, nil)
				cb := &Callbacks{Deps: Deps{SnapshotManager: sm}}
				mockey.Mock((*snapshotAllocator).AllocID).Return(int64(9001), nil).Build()
				mockey.Mock((*snapshotHandler).GenSnapshot).Return(snapshot.ReplicaSnapshotTestData(), nil).Build()
				builder := message.NewCreateSnapshotMessageBuilderV2().WithHeader(&message.CreateSnapshotMessageHeader{
					CollectionId: 100, SnapshotId: tc.id, Name: "snapshot",
				}).WithBody(&message.CreateSnapshotMessageBody{}).WithBroadcast([]string{"p_100v0"})
				if tc.local {
					builder.WithUnreplicable()
				}
				result := message.BroadcastResultCreateSnapshotMessageV2{
					Message: message.MustAsBroadcastCreateSnapshotMessageV2(builder.MustBuildBroadcast()),
					Results: map[string]*message.AppendResult{"p_100v0": {TimeTick: 123, LastConfirmedMessageID: rmq.NewRmqID(10)}},
				}
				require.NoError(t, cb.CreateSnapshotV2AckCallback(ctx, result))
				entries, err := metastore.ListValues[*datapb.SnapshotInfo](ctx, snapshot.SnapshotCatalogForTest(source), metastore.SnapshotType, nil)
				require.NoError(t, err)
				require.Len(t, entries, 1)
				require.Equal(t, datapb.SnapshotState_SnapshotStateCommitted, entries[0].GetState())
				require.Equal(t, tc.replicable, entries[0].GetReplicable())
				data, err := sm.ReadSnapshotData(ctx, 100, "snapshot")
				require.NoError(t, err)
				require.EqualValues(t, 9001, data.SnapshotInfo.GetId())
				require.Equal(t, tc.replicable, data.SnapshotInfo.GetReplicable())
			})
		})
	}
}
