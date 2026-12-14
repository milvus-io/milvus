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
	"fmt"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/snapshot"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestSnapshotRejectsRenameBeforeNameLock(t *testing.T) {
	for _, move := range []bool{false, true} {
		t.Run(fmt.Sprint(move), func(t *testing.T) {
			old := &meta.CollectionInfo{ID: 100, DatabaseName: "db", Schema: &schemapb.CollectionSchema{Name: "before"}}
			current := &meta.CollectionInfo{ID: 100, DatabaseName: "db", Schema: &schemapb.CollectionSchema{Name: "after"}}
			if move {
				current.DatabaseName = "another_db"
				current.Schema = &schemapb.CollectionSchema{Name: "before"}
			}
			lookup := mockey.Mock((*snapshot.Manager).GetSnapshot).Return(nil, merr.ErrSnapshotNotFound).Build()
			defer lookup.UnPatch()
			collection := mockey.Mock((*embeddedHandler).GetCollection).Return(old, nil).Build()
			defer collection.UnPatch()
			start := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).Return(&embeddedBroadcastAPI{}, nil).Build()
			defer start.UnPatch()
			closeAPI := mockey.Mock((*embeddedBroadcastAPI).Close).Return().Build()
			defer closeAPI.UnPatch()
			// No allocator or Broadcast stub: rejection must happen before publishing.
			server := &Server{handler: &embeddedHandler{}, snapshotManager: snapshot.NewSnapshotManager(nil, nil, nil, nil, nil, nil, nil, nil), meta: meta.NewMetaWithCollections(current)}
			server.stateCode.Store(commonpb.StateCode_Healthy)
			status, err := server.CreateSnapshot(t.Context(), &datapb.CreateSnapshotRequest{Name: "snap", CollectionId: 100})
			require.NoError(t, err)
			require.ErrorIs(t, merr.Error(status), merr.ErrServiceNotReady)
		})
	}
}

func TestSnapshotPartitionDropIsShardLocal(t *testing.T) {
	m, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	m.ChunkManager = storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	server := &Server{meta: m}
	server.UpdateStateCode(commonpb.StateCode_Healthy)
	for id, ch := range map[int64]string{1: "v1", 2: "v2"} {
		require.NoError(t, m.AddSegment(t.Context(), meta.NewSegmentInfo(&datapb.SegmentInfo{ID: id, CollectionID: 100, PartitionID: 7, InsertChannel: ch, State: commonpb.SegmentState_Flushed})))
	}
	require.NoError(t, server.NotifyDropPartition(t.Context(), "v1", 100, []int64{7}, 100))
	require.Equal(t, commonpb.SegmentState_Dropped, m.GetSegment(t.Context(), 1).GetState())
	require.Equal(t, commonpb.SegmentState_Flushed, m.GetSegment(t.Context(), 2).GetState(), "another shard may still be capturing its earlier snapshot")
	require.NoError(t, server.NotifyDropPartition(t.Context(), "v1", 100, []int64{7}, 100))
	require.NoError(t, server.NotifyDropPartition(t.Context(), "v2", 100, []int64{7}, 100))
	require.Equal(t, commonpb.SegmentState_Dropped, m.GetSegment(t.Context(), 2).GetState())
	server.UpdateStateCode(commonpb.StateCode_Abnormal)
	require.Error(t, server.NotifyDropPartition(t.Context(), "v1", 100, []int64{7}, 100))
}

func TestSnapshotRecipeExcludesDroppingPartitions(t *testing.T) {
	coll := &meta.CollectionInfo{ID: 200, Schema: meta.NewTestSchema(), Partitions: []int64{1}, DroppingPartitions: []int64{2}, PartitionIDsByName: map[string]int64{"default": 1, "removed": 2}}
	data := &snapshotstorage.SnapshotData{SnapshotInfo: &datapb.SnapshotInfo{CollectionId: 200}, Segments: []*datapb.SegmentDescription{{SegmentId: 9}}}
	populateSnapshotMetadata(data, coll, nil)
	require.Equal(t, []int64{1}, data.SnapshotInfo.PartitionIds)
	require.Equal(t, map[string]int64{"default": 1}, data.Collection.Partitions)
	require.Len(t, coll.PartitionIDsByName, 2, "snapshot projection must not mutate shared collection metadata")
	require.EqualValues(t, 9, data.Segments[0].GetSegmentId())
}

func TestSnapshotRejectsNonV3BeforeBroadcast(t *testing.T) {
	h, _ := anchorFixture(t)
	s := h.s
	s.handler = &embeddedHandler{}
	s.snapshotManager = snapshot.NewSnapshotManager(nil, nil, nil, nil, nil, nil, nil, nil)
	defer mockey.Mock((*snapshot.Manager).GetSnapshot).Return(nil, merr.ErrSnapshotNotFound).Build().UnPatch()
	defer mockey.Mock((*embeddedHandler).GetCollection).Return(s.meta.GetCollection(1), nil).Build().UnPatch()
	defer mockey.Mock(broadcast.StartBroadcastWithResourceKeys).Return(&embeddedBroadcastAPI{}, nil).Build().UnPatch()
	defer mockey.Mock((*embeddedBroadcastAPI).Close).Return().Build().UnPatch()
	for _, version := range []int64{storage.StorageV1, storage.StorageV2, storage.StorageV3} {
		base := admissionSegment(1)
		base.StorageVersion = version
		s.meta.Segments.SetSegment(1, base)
		// No allocator is installed. Admission must fail before publishing the DDL.
		status, err := s.CreateSnapshot(t.Context(), &datapb.CreateSnapshotRequest{CollectionId: 1, Name: "snap"})
		require.NoError(t, err)
		if version == storage.StorageV3 {
			require.ErrorIs(t, merr.Error(status), merr.ErrServiceNotReady)
		} else {
			require.ErrorIs(t, merr.Error(status), merr.ErrOperationNotSupported)
		}
	}
}
