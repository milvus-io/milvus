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

package gc

import (
	"context"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type statsViews struct {
	dataview.Manager
	retained []*viewpb.GlobalStatsInfo
}

func (v *statsViews) ReferencedGlobalStats() []*viewpb.GlobalStatsInfo { return v.retained }

func TestGlobalStatsGC(t *testing.T) {
	paramtable.Init()
	ctx, root := t.Context(), t.TempDir()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	catalog := datacoord.NewCatalog(meta.NewMetaMemoryKV(), "")
	store := meta.NewMetaStoreWithCollections(catalog, 10)
	const channel = "coll-10_v0"
	store.PutCollection(&meta.CollectionInfo{ID: 10, Partitions: []int64{20}, VChannelNames: []string{channel}, Schema: meta.GlobalStatsTestSchema(100)})
	old := &model.GlobalStatsInfo{Key: model.GlobalStatsKey{CollectionID: 10, FieldID: 100, VChannel: channel, GlobalID: 1}, Version: 1, Format: "map", Main: 11, Partitions: []model.GlobalStatsPartition{{PartitionID: 20, Main: 12, Diffs: model.GlobalStatsDiffs{model.GlobalStatsSegment: {101: {FileIDs: []int64{10}}}}}}}
	current := old.Clone()
	current.Key.GlobalID = 2
	current.CompleteVersion = 1
	current.Main = 21
	current.Partitions[0].Main = 22
	for _, info := range []*model.GlobalStatsInfo{old, current} {
		require.NoError(t, catalog.Update(ctx, meta.GlobalStatsSnapshotActions(info)...))
	}
	mt, err := meta.NewMeta(ctx, catalog, nil, store, nil, meta.NoDomainMetas)
	require.NoError(t, err)
	t.Cleanup(mt.CloseManifestCommitExecutor)
	views := &statsViews{retained: []*viewpb.GlobalStatsInfo{old.IntoProto()}}
	mt.DataViewManager = views
	active := true
	gc := NewGarbageCollector(mt, nil, GcOption{Cli: cm, MissingTolerance: time.Hour, ActiveGlobalStats: func() map[model.GlobalStatsKey]*datapb.CompactionTask {
		if !active {
			return nil
		}
		plan := &datapb.GlobalStatsCompactionPlan{Partitions: []*datapb.GlobalStatsCompactionPartition{{InputDiffs: []*viewpb.GlobalStatsDiff{{FileIds: []int64{33}}}}}}
		record := &datapb.CompactionTask{GlobalStatsCompaction: plan}
		return map[model.GlobalStatsKey]*datapb.CompactionTask{old.Key: record, current.Key: record}
	}})
	t.Cleanup(gc.Close)
	diff := func(id int64) string { return storage.GlobalBM25DiffPath(root, 10, channel, 100, id) }
	main := func(instance, id int64) string {
		return storage.GlobalBM25MainPath(root, 10, channel, 100, instance, id)
	}
	past := time.Now().Add(-2 * time.Hour)
	for _, file := range []string{diff(10), diff(30), diff(31), diff(33), diff(32) + ".future", main(1, 11), main(1, 12), main(2, 21), main(2, 22), main(2, 23)} {
		require.NoError(t, cm.Write(ctx, file, []byte("stats")))
		if file != diff(31) {
			require.NoError(t, os.Chtimes(file, past, past))
		}
	}
	gc.recycleGlobalStatsOrphans(ctx)
	require.FileExists(t, main(2, 23))
	require.FileExists(t, diff(33))
	require.NoFileExists(t, diff(30))
	require.FileExists(t, diff(31))
	require.FileExists(t, diff(32)+".future")
	gc.recycleGlobalStats(ctx, nil)
	active = false
	gc.recycleGlobalStats(ctx, nil)
	require.FileExists(t, main(1, 11))
	views.retained = nil
	_, err = gc.pauseUntil.Insert("snapshot", time.Now().Add(time.Hour))
	require.NoError(t, err)
	signal := make(chan gcCmd, 1)
	done := make(chan error)
	signal <- gcCmd{done: done}
	gc.recycleGlobalStats(ctx, signal)
	require.Empty(t, signal)
	gc.recycleGlobalStatsOrphans(ctx)
	require.FileExists(t, main(1, 11))
	require.FileExists(t, main(2, 23))
	gc.pauseUntil.Delete("snapshot")
	gc.recycleGlobalStats(ctx, nil)
	require.NoFileExists(t, main(1, 11))
	require.NoFileExists(t, main(1, 12))
	gc.recycleGlobalStatsOrphans(ctx)
	require.NoFileExists(t, main(2, 23))
	require.NoFileExists(t, diff(33))
	require.FileExists(t, main(2, 21))
	require.FileExists(t, main(2, 22))
	require.FileExists(t, diff(10))
	// A collection may disappear without leaving a channel checkpoint or any segments.
	store.RemoveCollection(10)
	for _, pending := range []message.MessageType{message.MessageTypeCreateCollection, message.MessageTypeRestoreSnapshot} {
		t.Run(pending.String(), func(t *testing.T) {
			defer mockey.Mock(broadcast.HasPendingBroadcast).To(func(id int64, types ...message.MessageType) bool {
				return id == 10 && slices.Contains(types, pending)
			}).Build().UnPatch()
			gc.recycleGlobalStats(ctx, nil)
			require.FileExists(t, main(2, 21))
			require.True(t, mt.HasGlobalStats(10, channel))
		})
	}
	gc.recycleGlobalStats(ctx, nil)
	gc.recycleGlobalStatsOrphans(ctx)
	require.NoFileExists(t, main(2, 21))
	require.NoFileExists(t, diff(10))
	heads, err := metastore.ListGlobalStats(ctx, catalog)
	require.NoError(t, err)
	require.Empty(t, heads)

	t.Run("bounded orphan batches", func(t *testing.T) {
		var batches []int
		defer mockey.Mock((*storage.LocalChunkManager).WalkWithPrefix).To(func(_ *storage.LocalChunkManager, _ context.Context, _ string, _ bool, walk storage.ChunkObjectWalkFunc) error {
			for id := range globalStatsGCBatchSize + 1 {
				require.True(t, walk(&storage.ChunkObjectInfo{FilePath: diff(int64(id + 1)), ModifyTime: past}))
			}
			return nil
		}).Build().UnPatch()
		defer mockey.Mock((*GarbageCollector).RemoveObjectFiles).To(func(_ *GarbageCollector, _ context.Context, files map[string]struct{}, _ func() bool) error {
			batches = append(batches, len(files))
			return nil
		}).Build().UnPatch()
		gc.recycleGlobalStatsOrphans(ctx)
		require.Equal(t, []int{globalStatsGCBatchSize, 1}, batches)

		ids := make([]int64, globalStatsGCBatchSize+1)
		for i := range ids {
			ids[i] = int64(i + 1)
		}
		views.retained = []*viewpb.GlobalStatsInfo{{Partitions: []*viewpb.GlobalStatsPartition{{
			Diffs: []*viewpb.GlobalStatsDiff{{FileIds: ids}},
		}}}}
		scans := 0
		gc.Option.ActiveGlobalStats = func() map[model.GlobalStatsKey]*datapb.CompactionTask {
			scans++
			return nil
		}
		batches = nil
		gc.recycleGlobalStatsOrphans(ctx)
		require.Empty(t, batches)
		require.Equal(t, 1, scans, "live files after the first batch need no new scan")
	})
}
