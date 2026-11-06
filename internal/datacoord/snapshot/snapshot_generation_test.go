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
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/datacoord/copysegment"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestSnapshotGenerationRestoreAdmissionAndRecovery(t *testing.T) {
	mockey.PatchConvey("persist the source ID and use it after job recovery", t, func() {
		m := NewReplicaSnapshotTestMeta(t)
		data := ReplicaSnapshotTestData()
		require.NoError(t, m.SaveSnapshot(t.Context(), data))
		copies, segmentMeta := newRestoreCopyTestMeta(t, copysegment.CreateTestCopyTask(101, 2).(*copysegment.Task))
		sm := &Manager{snapshotMeta: m, copySegmentMeta: copies, meta: segmentMeta.Meta, handler: &restoreHandlerTarget{}}
		mockey.Mock((*restoreHandlerTarget).GetCollection).Return(&meta.CollectionInfo{}, nil).Build()
		mockey.Mock((*Manager).buildPartitionMapping).Return(map[int64]int64{}, nil).Build()
		mockey.Mock((*Manager).buildChannelMapping).Return(map[string]string{}, nil).Build()
		id, err := sm.restoreData(t.Context(), 100, "snapshot", "", 200, 101, 77, false, "", "",
			&restorePublication{createsCollection: true, replicated: true, snapshotID: 9001})
		require.NoError(t, err)
		require.EqualValues(t, 101, id)
		_, err = m.getSnapshotByID(t.Context(), 101, "snapshot", 9001)
		require.ErrorIs(t, err, merr.ErrSnapshotNotFound, "ID must still belong to the declared source collection")
		_, _, _, err = m.UnpinSnapshot(t.Context(), 77)
		require.NoError(t, err)
		require.NoError(t, m.DropSnapshot(t.Context(), 100, "snapshot"))
		data.SnapshotInfo.Id = 9002
		require.NoError(t, m.SaveSnapshot(t.Context(), data))
		recovered, err := copysegment.NewCopySegmentMeta(t.Context(), segmentMeta.Catalog, segmentMeta.Meta, nil, nil, nil)
		require.NoError(t, err)
		job := recovered.GetJob(t.Context(), 101)
		require.EqualValues(t, 9001, job.GetSnapshotId())
		_, err = copysegment.LoadCopySnapshotForTest(t.Context(), job, m, m.readManifestIndexes)
		require.ErrorIs(t, err, merr.ErrSnapshotNotFound, "restart must not acquire the new namesake")
		_, err = m.ensureRestorePinByID(t.Context(), 100, "snapshot", 78, 9001)
		require.ErrorIs(t, err, merr.ErrSnapshotNotFound)
		info, err := m.GetSnapshot(t.Context(), 100, "snapshot")
		require.NoError(t, err)
		require.Empty(t, info.GetPinIds())
	})
}

func TestSnapshotGenerationReadRejectsChangedBundle(t *testing.T) {
	mockey.PatchConvey("catalog identity cannot mask a replaced metadata bundle", t, func() {
		m := NewReplicaSnapshotTestMeta(t)
		require.NoError(t, m.SaveSnapshot(t.Context(), ReplicaSnapshotTestData()))
		data := ReplicaSnapshotTestData()
		data.SnapshotInfo.Id = 9002
		mockey.Mock((*snapshotstorage.SnapshotReader).ReadSnapshot).Return(data, nil).Build()
		_, err := m.ReadSnapshotDataByID(t.Context(), 100, "snapshot", true, 9001)
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
	})
}

func TestSnapshotGenerationHeaderRoundTrip(t *testing.T) {
	for _, header := range []proto.Message{
		&messagespb.DropSnapshotMessageHeader{SnapshotId: 9001},
		&messagespb.RestoreSnapshotMessageHeader{SnapshotId: 9001},
	} {
		encoded, err := proto.Marshal(header)
		require.NoError(t, err)
		decoded := header.ProtoReflect().New().Interface()
		require.NoError(t, proto.Unmarshal(encoded, decoded))
		require.True(t, proto.Equal(header, decoded))
	}
}
