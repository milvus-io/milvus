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

package gc

import (
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/snapshot"
	"github.com/milvus-io/milvus/internal/metacache"
	kvdatacoord "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestReplicatedSnapshotPendingGCDoesNotDeletePublishedRetry(t *testing.T) {
	m := snapshot.NewReplicaSnapshotTestMeta(t)
	stale := &datapb.SnapshotInfo{Id: 9001, CollectionId: 100, Name: "snapshot", State: datapb.SnapshotState_SnapshotStatePending}
	require.NoError(t, snapshot.SnapshotCatalogForTest(m).SaveSnapshot(t.Context(), stale))
	// The GC list captured stale before the callback retried and committed.
	require.NoError(t, m.SaveSnapshot(t.Context(), snapshot.ReplicaSnapshotTestData()))
	gc := &GarbageCollector{Meta: meta.NewEmptyTestMeta(), Option: GcOption{SnapshotMeta: m, Cli: nil}}
	cleaned, err := gc.recyclePendingSnapshot(t.Context(), stale)
	require.NoError(t, err)
	require.False(t, cleaned)
	data, err := m.ReadSnapshotData(t.Context(), 100, "snapshot", false)
	require.NoError(t, err)
	require.EqualValues(t, 9001, data.SnapshotInfo.GetId())
	persisted, err := snapshot.SnapshotCatalogForTest(m).ListSnapshots(t.Context())
	require.NoError(t, err)
	require.Len(t, persisted, 1)
	require.Equal(t, datapb.SnapshotState_SnapshotStateCommitted, persisted[0].GetState())
}

func TestReplicatedSnapshotPendingGCRetry(t *testing.T) {
	for _, failure := range []string{"", "manifests", "metadata", "catalog"} {
		t.Run(failure, func(t *testing.T) {
			mockey.PatchConvey("pending cleanup preserves retryability", t, func() {
				m := snapshot.NewReplicaSnapshotTestMeta(t)
				cli := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
				pending := &datapb.SnapshotInfo{Id: 9001, CollectionId: 100, Name: "snapshot", State: datapb.SnapshotState_SnapshotStatePending}
				require.NoError(t, snapshot.SnapshotCatalogForTest(m).SaveSnapshot(t.Context(), pending))
				manifestDir, metadataPath := snapshotstorage.GetSnapshotPaths(cli.RootPath(), 100, 9001)
				require.NoError(t, cli.Write(t.Context(), manifestDir+"segment.avro", []byte("manifest")))
				require.NoError(t, cli.Write(t.Context(), metadataPath, []byte("metadata")))
				var patch *mockey.Mocker
				switch failure {
				case "manifests":
					patch = mockey.Mock((*storage.LocalChunkManager).RemoveWithPrefix).Return(merr.ErrServiceUnavailable).Build()
				case "metadata":
					patch = mockey.Mock((*storage.LocalChunkManager).Remove).Return(merr.ErrServiceUnavailable).Build()
				case "catalog":
					patch = mockey.Mock((*kvdatacoord.Catalog).DropSnapshot).Return(merr.ErrServiceUnavailable).Build()
				}
				gc := &GarbageCollector{Meta: meta.NewEmptyTestMeta(), Option: GcOption{SnapshotMeta: m, Cli: cli}}
				// Exercise the real sweep as well as retrying the failed entry.
				mockey.Mock((*snapshot.SnapshotMeta).GetPendingSnapshots).Return([]*datapb.SnapshotInfo{pending}, nil).Build()
				gc.recycleSnapshots(t.Context(), nil)
				persisted, err := snapshot.SnapshotCatalogForTest(m).ListSnapshots(t.Context())
				require.NoError(t, err)
				if patch != nil {
					require.Len(t, persisted, 1, "failed cleanup must retain its durable retry record")
					patch.UnPatch()
					cleaned, err := gc.recyclePendingSnapshot(t.Context(), pending)
					require.NoError(t, err)
					require.True(t, cleaned)
				} else {
					require.Empty(t, persisted)
				}
				persisted, err = snapshot.SnapshotCatalogForTest(m).ListSnapshots(t.Context())
				require.NoError(t, err)
				require.Empty(t, persisted)
				exists, err := cli.Exist(t.Context(), metadataPath)
				require.NoError(t, err)
				require.False(t, exists)
			})
		})
	}
}

func TestRestoreL0RetirementProofIsRetained(t *testing.T) {
	collector := &GarbageCollector{Meta: meta.NewEmptyTestMeta()}
	segment := meta.NewSegmentInfo(&datapb.SegmentInfo{ID: 1, Level: datapb.SegmentLevel_L0, State: commonpb.SegmentState_Dropped, Compacted: true, IsImporting: true})
	require.False(t, collector.checkDroppedSegmentGC(segment, nil, nil, 0))
}

func TestRestoreCollectionGCUsesLifecycleState(t *testing.T) {
	for _, state := range []etcdpb.CollectionState{etcdpb.CollectionState_CollectionCreated, etcdpb.CollectionState_CollectionRestoring, etcdpb.CollectionState_CollectionDropping} {
		t.Run(state.String(), func(t *testing.T) {
			snapshots := snapshot.NewReplicaSnapshotTestMeta(t)
			require.NoError(t, snapshots.SaveSnapshot(t.Context(), snapshot.ReplicaSnapshotTestData()))
			catalog := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "", "")
			m := &meta.Meta{Ctx: t.Context(), MetaStore: metacache.NewMetaStore(catalog), Catalog: catalog, ChannelSync: meta.NewChannelSync()}
			m.AddCollection(&meta.CollectionInfo{ID: 100, State: state})
			m.Segments = meta.NewSegmentsInfo(m.MetaStore)
			channel := "pchan_100v0"
			require.NoError(t, catalog.SaveChannelCheckpoint(t.Context(), channel, &msgpb.MsgPosition{ChannelName: channel, Timestamp: 123}))
			collector := NewGarbageCollector(m, meta.NewMockHandlerWithMeta(m), GcTestDomainOption(&snapshot.SnapshotTestMetas{SnapshotMeta: snapshots}, GcOption{}))
			collector.recycleSnapshots(t.Context(), nil)
			collector.RecycleChannelCPMeta(t.Context(), nil)
			_, snapshotRetained := snapshots.SnapshotID2Info.Get(int64(9001))
			checkpoints, err := catalog.ListChannelCheckpoint(t.Context())
			require.NoError(t, err)
			if state == etcdpb.CollectionState_CollectionDropping {
				require.False(t, snapshotRetained)
				require.NotContains(t, checkpoints, channel)
			} else {
				require.True(t, snapshotRetained)
				require.Contains(t, checkpoints, channel)
			}
		})
	}
}
