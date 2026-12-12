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
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/snapshot"
	"github.com/milvus-io/milvus/internal/metastore/model"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestSnapshotCaptureProjectsOnlyClosedShardAndKeepsDeletes(t *testing.T) {
	m := meta.NewEmptyTestMeta()
	m.ChunkManager = storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	h := &ServerHandler{s: &Server{meta: m, domainMetas: domainMetas{indexMeta: &index.IndexMeta{}}}}
	seedCollections(h.s, &meta.CollectionInfo{ID: 200, Schema: meta.NewTestSchema(), ShardsNum: 2, VChannelNames: []string{"v1", "v2"}, Partitions: []int64{1}, PartitionIDsByName: map[string]int64{"default": 1}})
	for id, channel := range map[int64]string{11: "v1", 12: "v2", 13: "v1", 14: "v1"} {
		tick := uint64(50)
		if id == 13 {
			tick = 150
		}
		info := &datapb.SegmentInfo{ID: id, CollectionID: 200, PartitionID: 1, InsertChannel: channel, State: commonpb.SegmentState_Flushed, StartPosition: &msgpb.MsgPosition{ChannelName: channel, Timestamp: tick}}
		if id == 14 {
			info.Level = datapb.SegmentLevel_L0
			info.Deltalogs = []*datapb.FieldBinlog{{FieldID: 1, Binlogs: []*datapb.Binlog{{LogID: id, LogSize: 1}}}}
		} else {
			info.Binlogs = []*datapb.FieldBinlog{{FieldID: 1, Binlogs: []*datapb.Binlog{{LogID: id, LogSize: 1}}}}
		}
		m.Segments.SetSegment(id, meta.NewSegmentInfo(info))
	}
	indexes := mockey.Mock((*index.IndexMeta).GetIndexesForCollection).Return([]*model.Index{}).Build()
	defer indexes.UnPatch()
	cut := &msgpb.MsgPosition{ChannelName: "v1", Timestamp: 100}
	data, err := h.GenSnapshotShard(context.Background(), 200, cut)
	require.NoError(t, err)
	var ids []int64
	for _, s := range data.Segments {
		ids = append(ids, s.GetSegmentId())
	}
	require.ElementsMatch(t, []int64{11, 14}, ids)
	// Neither another shard nor an already visible suffix may contaminate a
	// capture. Production's barrier additionally prevents that suffix publish.
	deltas := mockey.Mock((*ServerHandler).GetDeltaLogFromCompactTo).Return([]*datapb.FieldBinlog(nil), merr.WrapErrServiceUnavailableMsg("delta metadata unavailable")).Build()
	defer deltas.UnPatch()
	_, err = h.GenSnapshotShard(t.Context(), 200, cut)
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
}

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
	require.NoError(t, server.NotifyDropPartition(t.Context(), "v1", 100, []int64{7}))
	require.Equal(t, commonpb.SegmentState_Dropped, m.GetSegment(t.Context(), 1).GetState())
	require.Equal(t, commonpb.SegmentState_Flushed, m.GetSegment(t.Context(), 2).GetState(), "another shard may still be capturing its earlier snapshot")
	require.NoError(t, server.NotifyDropPartition(t.Context(), "v1", 100, []int64{7}))
	require.NoError(t, server.NotifyDropPartition(t.Context(), "v2", 100, []int64{7}))
	require.Equal(t, commonpb.SegmentState_Dropped, m.GetSegment(t.Context(), 2).GetState())
	server.UpdateStateCode(commonpb.StateCode_Abnormal)
	require.Error(t, server.NotifyDropPartition(t.Context(), "v1", 100, []int64{7}))
}

func TestSnapshotRecipeExcludesDroppingPartitions(t *testing.T) {
	m := meta.NewEmptyTestMeta()
	h := &ServerHandler{s: &Server{meta: m, domainMetas: domainMetas{indexMeta: &index.IndexMeta{}}}}
	coll := &meta.CollectionInfo{ID: 200, Schema: meta.NewTestSchema(), Partitions: []int64{1}, DroppingPartitions: []int64{2}, PartitionIDsByName: map[string]int64{"default": 1, "removed": 2}}
	seedCollections(h.s, coll)
	indexes := mockey.Mock((*index.IndexMeta).GetIndexesForCollection).Return([]*model.Index{}).Build()
	defer indexes.UnPatch()
	data := &snapshotstorage.SnapshotData{SnapshotInfo: &datapb.SnapshotInfo{CollectionId: 200}, Segments: []*datapb.SegmentDescription{{SegmentId: 9}}}
	require.NoError(t, h.PopulateSnapshotMetadata(t.Context(), data))
	require.Equal(t, []int64{1}, data.SnapshotInfo.PartitionIds)
	require.Equal(t, map[string]int64{"default": 1}, data.Collection.Partitions)
	require.Len(t, coll.PartitionIDsByName, 2, "snapshot projection must not mutate shared collection metadata")
	require.EqualValues(t, 9, data.Segments[0].GetSegmentId())
}
