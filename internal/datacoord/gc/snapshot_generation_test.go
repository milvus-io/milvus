// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package gc

import (
	"context"
	"path"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/snapshot"
	"github.com/milvus-io/milvus/internal/metastore"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func gcSnapshotGeneration(root string, id, segmentID, revision int64) *snapshotstorage.SnapshotData {
	return &snapshotstorage.SnapshotData{
		SnapshotInfo: &datapb.SnapshotInfo{Id: id, Name: "cut", CollectionId: 1, PartitionIds: []int64{2}},
		Collection:   &datapb.CollectionDescription{Schema: &schemapb.CollectionSchema{Name: "source"}},
		Segments: []*datapb.SegmentDescription{{
			SegmentId: segmentID, PartitionId: 2, StorageVersion: storage.StorageV3,
			ManifestPath: packed.MarshalManifestPath(path.Join(root, "insert_log/1/2/3"), revision),
			IndexFiles:   []*indexpb.IndexFilePathInfo{{BuildID: segmentID + 100}},
		}},
	}
}

func openGCGenerations(t *testing.T, gc *GarbageCollector) (*snapshot.SnapshotMeta, *snapshot.Manager) {
	t.Helper()
	sm, err := snapshot.NewSnapshotMeta(t.Context(), gc.Meta.Catalog, gc.Option.Cli)
	require.NoError(t, err)
	t.Cleanup(sm.Close)
	gc.Option.SnapshotMeta = sm
	return sm, snapshot.NewSnapshotManager(gc.Meta, sm, nil, nil, meta.NewMockHandler(), nil, nil, nil)
}

func TestPendingSnapshotGCDoesNotDeleteReplayedGeneration(t *testing.T) {
	ctx := t.Context()
	gc, _ := gcViewFixture(t)
	sm, _ := openGCGenerations(t, gc)
	root := gc.Option.Cli.RootPath()
	pending := &datapb.SnapshotInfo{Id: 10, CollectionId: 1, Name: "cut", State: datapb.SnapshotState_SnapshotStatePending}
	require.NoError(t, gc.Meta.Catalog.Update(ctx, metastore.SaveSnapshot(pending)))
	dir, metadata := snapshotstorage.GetSnapshotPaths(root, 1, 10)
	manifest := snapshotstorage.GetSegmentManifestPath(dir, 3)
	require.NoError(t, gc.Option.Cli.Write(ctx, manifest, []byte("stale")))
	candidates, err := sm.GetPendingSnapshots(ctx, time.Second)
	require.NoError(t, err)
	require.Len(t, candidates, 1)
	sm.SetSnapshotPending(1)
	removed, err := gc.recyclePendingSnapshot(ctx, candidates[0])
	require.NoError(t, err)
	require.False(t, removed)
	assertGCFiles(t, gc, true, manifest)
	require.NoError(t, sm.SaveSnapshot(ctx, gcSnapshotGeneration(root, 10, 3, 1)))
	sm.ClearSnapshotPending(1)
	removed, err = gc.recyclePendingSnapshot(ctx, candidates[0])
	require.NoError(t, err)
	require.False(t, removed)
	assertGCFiles(t, gc, true, manifest, metadata)
	rows, err := metastore.ListValues[*datapb.SnapshotInfo](ctx, gc.Meta.Catalog, metastore.SnapshotType, nil)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, datapb.SnapshotState_SnapshotStateCommitted, rows[0].GetState())
}

func TestDeletingSnapshotGCReapsExpiredPins(t *testing.T) {
	ctx := t.Context()
	gc, _ := gcViewFixture(t)
	sm, manager := openGCGenerations(t, gc)
	root := gc.Option.Cli.RootPath()
	for _, id := range []int64{10, 11} {
		require.NoError(t, sm.SaveSnapshot(ctx, gcSnapshotGeneration(root, id, id, 1)))
		_, _, err := sm.PinSnapshot(ctx, 1, "cut", 1)
		require.NoError(t, err)
		if id == 11 {
			_, _, err = sm.PinSnapshot(ctx, 1, "cut", 0)
			require.NoError(t, err)
		}
		require.NoError(t, manager.DropSnapshotWithID(ctx, 1, "cut", id))
		require.True(t, sm.SnapshotID2RefIndex.Contain(id))
	}
	require.Eventually(t, func() bool {
		gc.recycleSnapshots(ctx, nil)
		info, ok := sm.SnapshotID2Info.Get(11)
		return !sm.SnapshotID2Info.Contain(10) && ok && len(info.GetPinIds()) == 1
	}, 5*time.Second, 50*time.Millisecond)
	rows, err := sm.GetDeletingSnapshots(ctx)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.EqualValues(t, 11, rows[0].GetId())
	require.Len(t, rows[0].GetPinIds(), 1)
	require.Empty(t, rows[0].GetPinExpireAtMs())
	require.False(t, sm.IsBuildIDGCBlocked(1, 110))
	require.True(t, sm.IsBuildIDGCBlocked(1, 111))
	_, old := snapshotstorage.GetSnapshotPaths(root, 1, 10)
	_, held := snapshotstorage.GetSnapshotPaths(root, 1, 11)
	assertGCFiles(t, gc, false, old)
	assertGCFiles(t, gc, true, held)
}

func TestSnapshotDeletingGenerationSurvivesNameReuseAndReload(t *testing.T) {
	for _, cascade := range []bool{false, true} {
		name := "DropSnapshot"
		if cascade {
			name = "DropSnapshotsByCollection"
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			gc, _ := gcViewFixture(t)
			root := gc.Option.Cli.RootPath()
			sm, manager := openGCGenerations(t, gc)
			first := gcSnapshotGeneration(root, 10, 3, 1)
			require.NoError(t, sm.SaveSnapshot(ctx, first))
			oldDir, oldMeta := snapshotstorage.GetSnapshotPaths(root, 1, 10)
			oldAvro := snapshotstorage.GetSegmentManifestPath(oldDir, 3)
			assertGCFiles(t, gc, true, oldAvro, oldMeta)

			pin, _, err := sm.PinSnapshot(ctx, 1, "cut", 0)
			require.NoError(t, err)
			require.True(t, sm.IsPinActive(pin))
			if cascade {
				require.NoError(t, manager.DropSnapshotsByCollection(ctx, 1))
			} else {
				require.NoError(t, manager.DropSnapshotWithID(ctx, 1, "cut", 10))
			}
			require.NoError(t, manager.DropSnapshotWithID(ctx, 1, "cut", 10))
			info, ok := sm.SnapshotID2Info.Get(10)
			require.True(t, ok)
			require.Equal(t, datapb.SnapshotState_SnapshotStateDeleting, info.GetState())
			require.Equal(t, []int64{pin}, info.GetPinIds())
			_, err = sm.GetSnapshot(ctx, 1, "cut")
			require.ErrorIs(t, err, merr.ErrSnapshotNotFound)
			_, _, err = sm.PinSnapshot(ctx, 1, "cut", 0)
			require.ErrorIs(t, err, merr.ErrSnapshotNotFound)
			list, err := sm.ListSnapshots(ctx, 0, 0)
			require.NoError(t, err)
			require.Empty(t, list)
			require.Empty(t, sm.GetActiveCollectionIDs())
			gc.recycleSnapshots(ctx, nil)
			assertGCFiles(t, gc, true, oldAvro, oldMeta)

			// Reuse the name immediately. Replay returns the committed ID
			// without reading the source again.
			gen := mockey.Mock((*meta.MockHandler).GenSnapshot).To(func(_ *meta.MockHandler, _ context.Context, _ int64, _ []*msgpb.MsgPosition) (*snapshotstorage.SnapshotData, error) {
				return gcSnapshotGeneration(root, 11, 4, 3), nil
			}).Build()
			defer gen.UnPatch()
			header := &message.CreateSnapshotMessageHeader{CollectionId: 1, Name: "cut", SnapshotId: 11}
			for range 2 {
				id, err := manager.CreateSnapshotFromAck(ctx, header, nil, nil, true)
				require.NoError(t, err)
				require.EqualValues(t, 11, id)
			}
			require.Equal(t, 1, gen.Times())
			header.SnapshotId = 12
			_, err = manager.CreateSnapshotFromAck(ctx, header, nil, nil, true)
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
			require.NoError(t, manager.DropSnapshotWithID(ctx, 1, "cut", 10))
			sm.Close()
			sm, manager = openGCGenerations(t, gc)
			require.True(t, sm.IsPinActive(pin))
			require.Eventually(t, func() bool {
				manifests, _, complete := sm.RetainedManifests()
				return complete && len(manifests[3]) == 1 && manifests[3][0] == first.Segments[0].GetManifestPath()
			}, 5*time.Second, time.Millisecond*10)
			require.True(t, sm.IsSegmentGCBlocked(1, 3))
			require.True(t, sm.IsBuildIDGCBlocked(1, 103))
			require.False(t, sm.IsBuildIDGCBlocked(1, 900))
			byID, err := sm.ReadSnapshotDataByID(ctx, 1, "cut", true, 10)
			require.NoError(t, err)
			require.EqualValues(t, 3, byID.Segments[0].GetSegmentId())
			byPin, err := sm.ReadSnapshotDataByPin(ctx, 1, "cut", true, pin)
			require.NoError(t, err)
			require.EqualValues(t, 10, byPin.SnapshotInfo.GetId())
			byName, err := sm.ReadSnapshotDataByPin(ctx, 1, "cut", true, 0)
			require.NoError(t, err)
			require.EqualValues(t, 11, byName.SnapshotInfo.GetId())
			require.True(t, byName.SnapshotInfo.GetReplicable())
			require.NoError(t, manager.DropSnapshotWithID(ctx, 1, "cut", 10))
			_, _, count, err := sm.UnpinSnapshot(ctx, pin)
			require.NoError(t, err)
			require.Zero(t, count)
			_, err = sm.ReadSnapshotDataByPin(ctx, 1, "cut", false, pin)
			require.ErrorIs(t, err, merr.ErrSnapshotNotFound)
			_, err = sm.ReadSnapshotDataByID(ctx, 1, "cut", false, 10)
			require.ErrorIs(t, err, merr.ErrSnapshotNotFound)
			// File failure must preserve both the retry marker and protection.
			fail := mockey.Mock((*storage.LocalChunkManager).RemoveWithPrefix).Return(merr.ErrServiceUnavailable).Build()
			gc.recycleSnapshots(ctx, nil)
			fail.UnPatch()
			assertGCFiles(t, gc, true, oldAvro, oldMeta)
			require.True(t, sm.IsBuildIDGCBlocked(1, 103))
			gc.recycleSnapshots(ctx, nil)
			assertGCFiles(t, gc, false, oldAvro, oldMeta)
			require.False(t, sm.IsSegmentGCBlocked(1, 3))
			require.False(t, sm.IsBuildIDGCBlocked(1, 103))
			require.False(t, sm.SnapshotID2Info.Contain(10))
			require.False(t, sm.SnapshotID2RefIndex.Contain(10))
			rows, err := metastore.ListValues[*datapb.SnapshotInfo](ctx, gc.Meta.Catalog, metastore.SnapshotType, nil)
			require.NoError(t, err)
			require.Len(t, rows, 1)
			require.EqualValues(t, 11, rows[0].GetId())
			require.True(t, sm.IsBuildIDGCBlocked(1, 104))
			require.NoError(t, manager.DropSnapshotWithID(ctx, 1, "cut", 10))
			newInfo, err := sm.GetSnapshot(ctx, 1, "cut")
			require.NoError(t, err)
			require.EqualValues(t, 11, newInfo.GetId())
			require.NoError(t, manager.DropSnapshotWithID(ctx, 1, "cut", 0))
			require.Empty(t, sm.GetActiveCollectionIDs())
			require.False(t, sm.IsBuildIDGCBlocked(1, 104))
		})
	}
}

func TestLOBGCReadsCurrentAndPublishedRevisions(t *testing.T) {
	gc, seg := gcViewFixture(t)
	sm, _ := openGCGenerations(t, gc)
	ctx := t.Context()
	base, _, err := packed.UnmarshalManifestPath(seg.GetManifestPath())
	require.NoError(t, err)
	loaded := pinGCView(t, gc.Meta, 3, 1)
	defer loaded.Deref()
	data := gcSnapshotGeneration(gc.Option.Cli.RootPath(), 10, 3, 2)
	require.NoError(t, sm.SaveSnapshot(ctx, data))
	lob := newLOBGCContext(gc)
	published, current := packed.MarshalManifestPath(base, 2), seg.GetManifestPath()
	for manifest, file := range map[string]string{published: "snapshot", current: "current"} {
		lob.cache.cache[manifest] = &lobManifestCacheEntry{cachedAt: time.Now(), lobFiles: []packed.LobFileInfo{{Path: "lobs/100/_data/" + file + ".vx"}}}
	}
	files, err := lob.collectUsedLOBFiles(ctx)
	require.NoError(t, err)
	require.Len(t, files, 2)
	for _, file := range []string{"snapshot", "current"} {
		require.Contains(t, files, "lobs/100/_data/"+file+".vx")
	}
	orphan := &storage.ChunkObjectInfo{FilePath: path.Join(gc.Option.Cli.RootPath(), "lobs/100/_data/orphan.vx")}
	require.NoError(t, gc.Option.Cli.Write(ctx, orphan.FilePath, []byte("orphan")))
	sm.RebuildAllSegmentProtection()
	// A stale snapshot generation independently blocks a converged collection.
	other := &storage.ChunkObjectInfo{FilePath: path.Join(gc.Option.Cli.RootPath(), "insert_log/2/2/lobs/100/_data/other.vx")}
	require.NoError(t, gc.Option.Cli.Write(ctx, other.FilePath, []byte("orphan")))
	lob.removeOrphanLOBFiles(ctx, []*storage.ChunkObjectInfo{orphan, other})
	assertGCFiles(t, gc, true, other.FilePath)
	assertGCFiles(t, gc, true, orphan.FilePath)
	_, err = lob.collectUsedLOBFiles(ctx)
	require.NoError(t, err)
	newReader := pinGCView(t, gc.Meta, 3, 3)
	lob.removeOrphanLOBFiles(ctx, []*storage.ChunkObjectInfo{orphan})
	assertGCFiles(t, gc, true, orphan.FilePath)
	defer newReader.Deref()
	loaded.Deref()
	require.NoError(t, gc.Meta.DataViewManager.GarbageCollect(ctx, 1, 1))
	lob.removeOrphanLOBFiles(ctx, []*storage.ChunkObjectInfo{orphan})
	assertGCFiles(t, gc, false, orphan.FilePath)
	defer mockey.Mock(packed.GetManifestLobFilesAsync).Return(nil, merr.ErrServiceUnavailable).Build().UnPatch()
	for _, unreadable := range []string{current, published} {
		entry := lob.cache.cache[unreadable]
		lob.cache.Invalidate(unreadable)
		files, err = lob.collectUsedLOBFiles(ctx)
		require.ErrorIs(t, err, merr.ErrServiceUnavailable)
		require.Nil(t, files)
		lob.cache.cache[unreadable] = entry
	}
	sm.SnapshotID2RefIndex.Insert(11, snapshot.NewSnapshotRefIndex())
	_, err = lob.collectUsedLOBFiles(ctx)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
}
