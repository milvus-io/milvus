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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

const gcChannel = "gc_1v0"

func installGCViews(t *testing.T, mt *meta.Meta, collection int64) {
	t.Helper()
	mt.DataViewManager = dataview.NewManager(mt.Catalog, nil)
	_, err := mt.DataViewManager.OnCreateCollection(t.Context(), dataview.CreateCollectionDataViewEvent{
		CollectionID: collection, VChannels: []string{gcChannel}, TransformStarts: map[string]uint64{gcChannel: 50},
	})
	require.NoError(t, err)
}

func pinGCView(t *testing.T, mt *meta.Meta, segmentID, version int64) dataview.DataViewRef {
	t.Helper()
	ctx := t.Context()
	segment := mt.GetSegment(ctx, segmentID)
	view, publish, abort, err := mt.DataViewManager.PrepareFlush(ctx, dataview.FlushDataViewEvent{
		CollectionID: segment.GetCollectionID(),
		Segments: []dataview.LoadableSegment{{
			VChannel: gcChannel, PartitionID: segment.GetPartitionID(), SegmentID: segmentID,
			ManifestVersion: version, TransformStartAfterTimetick: 80,
		}},
	})
	require.NoError(t, err)
	defer abort()
	require.NoError(t, mt.Catalog.Update(ctx, metastore.SaveDataView(view)))
	publish()
	ref, err := mt.DataViewManager.Latest(ctx, segment.GetCollectionID())
	require.NoError(t, err)
	return ref
}

func TestManifestIndexGCConvergesWithPinnedQueryViewAfterRestart(t *testing.T) {
	ctx := t.Context()
	mt, catalog, store, kv := index.PublishedBackfillFixture(t)
	const (
		collection = meta.RestartCollID
		segment    = meta.RestartSegID
		build      = meta.RestartBuildID
	)
	im := mt.IndexCatalog.(*index.IndexMeta)
	// A newer in-flight build already owns the (segment, index) slot. Reaping
	// the historical artifact must not hide this task, even across restart.
	require.NoError(t, im.AddSegmentIndex(ctx, &model.SegmentIndex{
		CollectionID: collection, PartitionID: index.RestartPartID, SegmentID: segment,
		IndexID: meta.RestartIndexID, BuildID: build + 1, IndexState: commonpb.IndexState_InProgress,
	}))
	checkReplacement := func(im *index.IndexMeta) {
		t.Helper()
		slots, ok := im.SegmentIndexes.Get(segment)
		require.True(t, ok)
		task, ok := slots.Get(meta.RestartIndexID)
		require.True(t, ok)
		require.EqualValues(t, build+1, task.BuildID)
		require.Equal(t, commonpb.IndexState_InProgress, task.IndexState)
	}
	require.NoError(t, im.MarkIndexAsDeleted(ctx, collection, []int64{meta.RestartIndexID}))
	installGCViews(t, mt, collection)
	original := mt.GetSegment(ctx, segment).GetManifestPath()
	_, version, err := packed.UnmarshalManifestPath(original)
	require.NoError(t, err)
	old := pinGCView(t, mt, segment, version)
	gc := NewGarbageCollector(mt, nil, GcOption{Cli: mt.ChunkManager, IndexMeta: im})
	t.Cleanup(gc.Close)
	notifications := captureUnlockedManifestNotifications(t, mt)
	var removed atomic.Int64
	defer mockey.Mock((*GarbageCollector).RemoveObjectFiles).To(func(_ *GarbageCollector, _ context.Context, files map[string]struct{}, allowed func() bool) error {
		require.NotEmpty(t, files)
		require.True(t, allowed())
		removed.Add(1)
		return nil
	}).Build().UnPatch()

	kv.FailAtomicUpdate = true
	gc.RecycleUnusedSegIndexes(ctx, nil)
	require.Equal(t, original, mt.GetSegment(ctx, segment).GetManifestPath())
	require.False(t, im.HasBuildInfo(build))
	require.Empty(t, *notifications)
	require.Zero(t, removed.Load())
	kv.FailAtomicUpdate = false
	gc.RecycleUnusedSegIndexes(ctx, nil)
	current := mt.GetSegment(ctx, segment).GetManifestPath()
	require.NotEqual(t, original, current)
	require.Equal(t, []string{current}, *notifications)
	require.Len(t, store.BackfillEntriesAt(original), 1)
	require.Empty(t, store.BackfillEntriesAt(current))
	require.Empty(t, mt.GetSegment(ctx, segment).GetIndexSummaries())
	tombstone, ok := im.GetIndexJob(build)
	require.True(t, ok)
	require.True(t, tombstone.IsDeleted)
	require.ElementsMatch(t, []string{"0", "1"}, tombstone.IndexFileKeys)
	checkReplacement(im)
	require.Zero(t, removed.Load())

	// A reloaded catalog has no live summary. Recovery must still know the
	// old file keys, and a reader of that revision must still be respected.
	reloaded := index.BootMigrationMeta(t, catalog, collection)
	reloaded.DataViewManager = mt.DataViewManager
	recovered := reloaded.IndexCatalog.(*index.IndexMeta)
	checkReplacement(recovered)
	next := NewGarbageCollector(reloaded, nil, GcOption{Cli: mt.ChunkManager, IndexMeta: recovered})
	t.Cleanup(next.Close)
	next.RecycleUnusedSegIndexes(ctx, nil)
	tombstone, ok = recovered.GetIndexJob(build)
	require.True(t, ok)
	require.True(t, tombstone.IsDeleted)
	require.Zero(t, removed.Load())

	_, latest, err := packed.UnmarshalManifestPath(current)
	require.NoError(t, err)
	loaded := pinGCView(t, reloaded, segment, latest)
	defer loaded.Deref()
	// The pinned cut can be published before the broadcaster releases its
	// view. Its build must remain protected across that handoff.
	sm, _ := openGCGenerations(t, next)
	sm.RegisterSnapshotProtection(&datapb.SnapshotInfo{CollectionId: collection}, []int64{segment}, []int64{build})
	old.Deref()
	next.RecycleUnusedSegIndexes(ctx, nil)
	require.True(t, recovered.HasBuildInfo(build))
	require.Zero(t, removed.Load())
	sm.RebuildAllSegmentProtection()
	next.RecycleUnusedSegIndexes(ctx, nil)
	require.EqualValues(t, 1, removed.Load())
	require.False(t, recovered.HasBuildInfo(build))
	checkReplacement(recovered)
	require.Equal(t, current, reloaded.GetSegment(ctx, segment).GetManifestPath())
	require.False(t, index.BootMigrationMeta(t, catalog, collection).IndexCatalog.(*index.IndexMeta).HasBuildInfo(build))
}

func gcViewFixture(t *testing.T) (*GarbageCollector, *meta.SegmentInfo) {
	t.Helper()
	mt, dm, err := newMemoryMetaWithSnapshot(t)
	require.NoError(t, err)
	root := t.TempDir()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	mt.AddCollection(&meta.CollectionInfo{ID: 1, VChannelNames: []string{gcChannel}})
	seg := meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 3, CollectionID: 1, PartitionID: 2, InsertChannel: gcChannel, State: commonpb.SegmentState_Flushed,
		Level: datapb.SegmentLevel_L1, StorageVersion: storage.StorageV3, ManifestPath: packed.MarshalManifestPath(path.Join(root, "insert_log/1/2/3"), 3),
		TextStatsLogs: map[int64]*datapb.TextIndexStats{100: {FieldID: 100, BuildID: 6, Version: 2}},
		JsonKeyStats:  map[int64]*datapb.JsonKeyStats{101: {FieldID: 101, BuildID: 7, Version: 2, JsonKeyStatsDataFormat: 2}},
	})
	require.NoError(t, mt.AddSegment(t.Context(), seg))
	installGCViews(t, mt, 1)
	gc := NewGarbageCollector(mt, nil, GcTestDomainOption(dm, GcOption{Cli: cm}))
	t.Cleanup(gc.Close)
	return gc, seg
}

func assertGCFiles(t *testing.T, gc *GarbageCollector, exist bool, files ...string) {
	t.Helper()
	for _, file := range files {
		present, err := gc.Option.Cli.Exist(t.Context(), file)
		require.NoError(t, err)
		require.Equal(t, exist, present, file)
	}
}

func TestGCPinnedRevisionSweepsAndConvergence(t *testing.T) {
	gc, seg := gcViewFixture(t)
	ctx := t.Context()
	root := gc.Option.Cli.RootPath()
	files := []string{
		path.Join(root, common.SegmentIndexV0Path, "5/1/2/3/key"),
		path.Join(root, common.SegmentIndexV1Path, "1/2/3/5/1/key"),
		path.Join(root, common.SegmentInsertLogPath, "1/2/3/_index/5/1/key"),
		path.Join(metautil.BuildTextIndexPrefix(root, 6, 1, 1, 2, 3, 100), "key"),
		path.Join(metautil.BuildJSONKeyStatsPrefix(root, 2, 7, 1, 1, 2, 3, 101), "key"),
		path.Join(metautil.BuildJSONKeyStatsPrefix(root, 1, 7, 2, 1, 2, 3, 101), "key"),
		path.Join(root, common.JSONIndexPath, "7/1/1/2/3/101/key"),
	}
	current := []string{
		path.Join(metautil.BuildTextIndexPrefix(root, 6, 2, 1, 2, 3, 100), "key"),
		path.Join(metautil.BuildJSONKeyStatsPrefix(root, 2, 7, 2, 1, 2, 3, 101), "key"),
		path.Join(root, common.JSONIndexPath, "7/2/1/2/3/101/key"),
	}
	for _, file := range append(files, current...) {
		require.NoError(t, gc.Option.Cli.Write(ctx, file, []byte("data")))
	}
	run := func() {
		gc.RecycleUnusedIndexFilesV0(ctx)
		gc.recycleUnusedIndexFilesV1(ctx)
		gc.RecycleUnusedBinlogFiles(ctx)
		gc.RecycleUnusedTextIndexFiles(ctx, nil)
		gc.RecycleUnusedJSONStatsFiles(ctx, nil)
		gc.RecycleUnusedJSONIndexFiles(ctx, nil)
	}
	base, _, err := packed.UnmarshalManifestPath(seg.GetManifestPath())
	require.NoError(t, err)
	var fail bool
	defer mockey.Mock((*meta.Meta).ReadManifestIndexesWithIO).To(func(_ *meta.Meta, _ context.Context, _ *packed.ManifestIOContext, manifest string, _ *indexpb.StorageConfig) ([]packed.ManifestIndexInfo, error) {
		require.Equal(t, packed.MarshalManifestPath(base, 1), manifest)
		if fail {
			return nil, merr.ErrServiceUnavailable
		}
		return []packed.ManifestIndexInfo{{BuildID: 5}}, nil
	}).Build().UnPatch()
	old := pinGCView(t, gc.Meta, 3, 1)
	loaded := pinGCView(t, gc.Meta, 3, 3)
	defer loaded.Deref()
	run()
	assertGCFiles(t, gc, true, files...)
	fail = true
	run()
	assertGCFiles(t, gc, true, files...)
	old.Deref()
	_, _, abort, err := gc.Meta.DataViewManager.PrepareFlush(ctx, dataview.FlushDataViewEvent{CollectionID: 1})
	require.NoError(t, err)
	defer abort()
	run()
	assertGCFiles(t, gc, true, files...)
	abort()
	run()
	assertGCFiles(t, gc, false, files...)
	assertGCFiles(t, gc, true, current...)
}

func TestGCSharedJSONFormatResolvesEachOwner(t *testing.T) {
	ctx := t.Context()
	gc, _ := gcViewFixture(t)
	sm, _ := openGCGenerations(t, gc)
	root := gc.Option.Cli.RootPath()
	require.NoError(t, gc.Meta.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 4, CollectionID: 1, PartitionID: 2, InsertChannel: gcChannel, State: commonpb.SegmentState_Flushed,
		JsonKeyStats: map[int64]*datapb.JsonKeyStats{101: {FieldID: 101, BuildID: 8, Version: 1, JsonKeyStatsDataFormat: 1}},
	})))
	// Segment 3 has moved to format 2. Segment 4 still needs format 1,
	// and segment 99 has disappeared from the catalog but has a snapshot.
	orphan := path.Join(metautil.BuildJSONKeyStatsPrefix(root, 1, 9, 1, 1, 2, 99, 101), "key")
	keep := []string{
		path.Join(metautil.BuildJSONKeyStatsPrefix(root, 1, 8, 1, 1, 2, 4, 101), "key"),
		path.Join(metautil.BuildJSONKeyStatsPrefix(root, 10, 7, 1, 1, 2, 3, 101), "key"),
		path.Join(root, common.JSONStatsPath, "1/malformed"),
	}
	for _, file := range append(keep, orphan) {
		require.NoError(t, gc.Option.Cli.Write(ctx, file, []byte("data")))
	}
	sm.RegisterSnapshotProtection(&datapb.SnapshotInfo{CollectionId: 1}, []int64{99}, nil)
	gc.RecycleUnusedJSONStatsFiles(ctx, nil)
	assertGCFiles(t, gc, true, append(keep, orphan)...)
	sm.RebuildAllSegmentProtection()
	gc.RecycleUnusedJSONStatsFiles(ctx, nil)
	assertGCFiles(t, gc, false, orphan)
	assertGCFiles(t, gc, true, keep...)
}

func TestQueuedV0DeletionRechecksReaders(t *testing.T) {
	for _, reader := range []string{"DataView", "snapshot", "pending"} {
		t.Run(reader, func(t *testing.T) {
			ctx := t.Context()
			gc, _ := gcViewFixture(t)
			sm, _ := openGCGenerations(t, gc)
			record := &model.SegmentIndex{
				CollectionID: 1, PartitionID: 2, SegmentID: 3, IndexID: 4, BuildID: 5,
				IndexVersion: 2, IndexState: commonpb.IndexState_Finished, IndexFileKeys: []string{"key"},
			}
			require.NoError(t, gc.Option.IndexMeta.AddSegmentIndex(ctx, record))
			root := path.Join(gc.Option.Cli.RootPath(), common.SegmentIndexV0Path, "5")
			old, current := path.Join(root, "1/2/3/key"), path.Join(root, "2/2/3/key")
			for _, file := range []string{old, current} {
				require.NoError(t, gc.Option.Cli.Write(ctx, file, []byte("data")))
			}
			// Stop the worker after the scanner has already approved the object.
			queued, resume, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(resume) })
			var guard func(*GarbageCollector, int64) (func(), bool)
			patch := mockey.Mock((*GarbageCollector).guardIndexGC).Origin(&guard).To(func(gc *GarbageCollector, id int64) (func(), bool) {
				close(queued)
				<-resume
				return guard(gc, id)
			}).Build()
			go func() {
				defer close(done)
				gc.RecycleUnusedIndexFilesV0(ctx)
			}()
			finish := sync.OnceFunc(func() {
				unblock()
				<-done
				patch.UnPatch()
			})
			defer finish()
			select {
			case <-queued:
			case <-done:
				t.Fatal("unlisted version was not queued")
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for delete worker")
			}
			var release func()
			switch reader {
			case "DataView":
				ref := pinGCView(t, gc.Meta, 3, 1)
				release = ref.Deref
			case "snapshot":
				sm.RegisterSnapshotProtection(&datapb.SnapshotInfo{CollectionId: 1}, nil, []int64{5})
				release = sm.RebuildAllSegmentProtection
			case "pending":
				sm.SetSnapshotPending(1)
				release = func() { sm.ClearSnapshotPending(1) }
			}
			finish()
			assertGCFiles(t, gc, true, old, current)
			release()
			gc.RecycleUnusedIndexFilesV0(ctx)
			assertGCFiles(t, gc, false, old)
			assertGCFiles(t, gc, true, current)
		})
	}
}

func TestGCL0RetainsTransformWindow(t *testing.T) {
	gc, _ := gcViewFixture(t)
	ctx := t.Context()
	old := pinGCView(t, gc.Meta, 3, 3)
	defer old.Deref()
	shard := old.DataView().GetShards()[0]
	require.EqualValues(t, 50, shard.GetGrowingTransformStartAfterTimetick())
	require.EqualValues(t, 80, shard.GetCompactedTransformStartAfterTimetick())
	for i, tc := range []struct {
		end                 uint64
		channel             string
		compacted, retained bool
	}{{0, gcChannel, true, true}, {50, gcChannel, true, false}, {51, gcChannel, true, true}, {55, gcChannel, false, false}, {1, "missing", true, true}} {
		id := int64(10 + i)
		seg := meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: id, CollectionID: 1, PartitionID: 2, InsertChannel: tc.channel, State: commonpb.SegmentState_Dropped,
			Level: datapb.SegmentLevel_L0, Compacted: tc.compacted, DmlPosition: &msgpb.MsgPosition{Timestamp: tc.end},
		})
		require.NoError(t, gc.Meta.AddSegment(ctx, seg))
		gc.RecycleDroppedSegment(ctx, NewGCManifestReadIO(t), id)
		require.Equal(t, tc.retained, gc.Meta.GetSegment(ctx, id) != nil, "case %d", i)
	}
}
