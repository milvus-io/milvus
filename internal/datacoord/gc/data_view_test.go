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
	"fmt"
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
	metastorekv "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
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

func TestDataViewGCIndependentSchedule(t *testing.T) {
	mt, dm, err := newMemoryMetaWithSnapshot(t)
	require.NoError(t, err)
	mt.AddCollection(&meta.CollectionInfo{ID: 1, VChannelNames: []string{gcChannel}})
	installGCViews(t, mt, 1)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	pinned, err := mt.DataViewManager.Latest(ctx, 1)
	require.NoError(t, err)
	require.NotNil(t, pinned)
	held := []dataview.DataViewRef{pinned}
	for id := int64(1); id <= 3; id++ {
		require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: id, CollectionID: 1, PartitionID: 1, InsertChannel: gcChannel, State: commonpb.SegmentState_Flushed,
		})))
		ref := pinGCView(t, mt, id, 1)
		if id == 1 {
			held = append(held, ref)
		} else {
			ref.Deref()
		}
	}
	count := func() int {
		views, err := mt.Catalog.List(ctx, metastore.DataViewType, nil, metastore.ListOptions{})
		if err != nil {
			return -1
		}
		return len(views.Values)
	}
	require.Equal(t, 4, count())
	gc := NewGarbageCollector(mt, nil, GcTestDomainOption(dm, GcOption{
		Enabled: true, Cli: storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir())),
		CheckInterval: time.Hour, ScanInterval: time.Hour,
		DataViewInterval: 10 * time.Millisecond, DataViewGC: mt.DataViewManager,
	}))
	defer gc.Close()
	gc.Start()
	// Only the two pinned versions and the latest survive the first sweep.
	require.Eventually(t, func() bool { return count() == 3 }, 5*time.Second, 5*time.Millisecond)
	// Release one version during each kind of physical GC pause.
	for i, collectionID := range []int64{1, 0} {
		require.NoError(t, gc.Pause(ctx, collectionID, "test", time.Hour))
		held[i].Deref()
		require.Eventually(t, func() bool { return count() == 2-i }, 5*time.Second, 5*time.Millisecond)
		require.True(t, gc.IsPaused(1))
		require.NoError(t, gc.Resume(ctx, collectionID, "test"))
	}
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
	require.NoError(t, reloaded.DataViewManager.GarbageCollect(ctx, collection, 1))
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
	gc, _ := gcViewFixture(t)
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
	reads := mockey.Mock((*meta.Meta).ReadManifestIndexesWithIO).Return(nil, merr.ErrServiceUnavailable).Build()
	defer reads.UnPatch()
	old := pinGCView(t, gc.Meta, 3, 1)
	loaded := pinGCView(t, gc.Meta, 3, 3)
	defer loaded.Deref()
	run()
	assertGCFiles(t, gc, true, files...)
	old.Deref() // Still acquirable until version GC.
	run()
	assertGCFiles(t, gc, true, files...)
	require.NoError(t, gc.Meta.DataViewManager.GarbageCollect(ctx, 1, 1))
	_, _, abort, err := gc.Meta.DataViewManager.PrepareFlush(ctx, dataview.FlushDataViewEvent{CollectionID: 1})
	require.NoError(t, err)
	defer abort()
	run()
	assertGCFiles(t, gc, true, files...)
	abort()
	run()
	assertGCFiles(t, gc, false, files...)
	assertGCFiles(t, gc, true, current...)
	require.Zero(t, reads.Times())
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
				release = func() {
					ref.Deref()
					current := pinGCView(t, gc.Meta, 3, 3)
					current.Deref()
					require.NoError(t, gc.Meta.DataViewManager.GarbageCollect(ctx, 1, 1))
				}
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

func advanceGCFrontier(t *testing.T, mt *meta.Meta, collection int64, ts uint64) dataview.DataViewRef {
	t.Helper()
	ctx := t.Context()
	view, publish, abort, err := mt.DataViewManager.PrepareFlush(ctx, dataview.FlushDataViewEvent{
		CollectionID: collection, GrowingTransformStarts: map[string]uint64{gcChannel: ts},
	})
	require.NoError(t, err)
	defer abort()
	require.NoError(t, mt.Catalog.Update(ctx, metastore.SaveDataView(view)))
	publish()
	ref, err := mt.DataViewManager.Latest(ctx, collection)
	require.NoError(t, err)
	t.Cleanup(ref.Deref)
	return ref
}

func TestGCManifestRetractionAfterDelayedRecompute(t *testing.T) {
	ctx := t.Context()
	const collection, segment, build = meta.RestartCollID, meta.RestartSegID, meta.RestartBuildID
	meta.WithSegmentIndexManifestWrites(t, false)
	meta.NewFakeManifestStore(t)
	mt := index.BootMigrationMeta(t, metastorekv.NewCatalog(meta.NewMetaMemoryKV(), ""), collection)
	index.SeedLegacyBackfillRecord(t, mt, segment, build)
	im := mt.IndexCatalog.(*index.IndexMeta)
	installGCViews(t, mt, collection)
	gc := NewGarbageCollector(mt, nil, GcOption{Cli: mt.ChunkManager, IndexMeta: im})
	t.Cleanup(gc.Close)
	_, m1, err := packed.UnmarshalManifestPath(mt.GetSegment(ctx, segment).GetManifestPath())
	require.NoError(t, err)
	first := pinGCView(t, mt, segment, m1)
	require.False(t, gc.dataViewBlocksManifestGC(ctx, collection, segment, nil))
	require.NoError(t, index.NewMigrationBackfillInspector(ctx, mt).BackfillIndexesForTest(ctx, segment, build))
	_, m2, err := packed.UnmarshalManifestPath(mt.GetSegment(ctx, segment).GetManifestPath())
	require.NoError(t, err)
	require.Greater(t, m2, m1)
	require.True(t, gc.dataViewBlocksManifestGC(ctx, collection, segment, nil))
	// A delayed recompute catches up before the GC retraction.
	second := pinGCView(t, mt, segment, m2)
	first.Deref()
	require.NoError(t, mt.DataViewManager.GarbageCollect(ctx, collection, 1))
	require.False(t, gc.dataViewBlocksManifestGC(ctx, collection, segment, nil))
	require.NoError(t, im.MarkIndexAsDeleted(ctx, collection, []int64{meta.RestartIndexID}))
	notifications := captureUnlockedManifestNotifications(t, mt)
	remove := mockey.Mock((*GarbageCollector).RemoveObjectFiles).Return(nil).Build()
	defer remove.UnPatch()
	gc.RecycleUnusedSegIndexes(ctx, nil)
	require.Len(t, *notifications, 1)
	_, m3, err := packed.UnmarshalManifestPath((*notifications)[0])
	require.NoError(t, err)
	require.Greater(t, m3, m2)
	require.True(t, gc.dataViewBlocksManifestGC(ctx, collection, segment, nil))
	require.Zero(t, remove.Times())
	require.True(t, im.HasBuildInfo(build))
	third := pinGCView(t, mt, segment, m3)
	defer third.Deref()
	second.Deref()
	require.NoError(t, mt.DataViewManager.GarbageCollect(ctx, collection, 1))
	reads := mockey.Mock((*meta.Meta).ReadManifestIndexesWithIO).Return(nil, merr.ErrServiceUnavailable).Build()
	defer reads.UnPatch()
	gc.RecycleUnusedSegIndexes(ctx, nil)
	require.Zero(t, reads.Times())
	require.Equal(t, 1, remove.Times())
	require.False(t, im.HasBuildInfo(build))
}

func TestGCForwardPinDuringManifestSweep(t *testing.T) {
	ctx := t.Context()
	mt, _, _, _ := index.PublishedBackfillFixture(t)
	const collection, segment, build = meta.RestartCollID, meta.RestartSegID, meta.RestartBuildID
	im := mt.IndexCatalog.(*index.IndexMeta)
	index.SeedLegacyBackfillRecord(t, mt, segment+1, build+1)
	require.NoError(t, index.NewMigrationBackfillInspector(ctx, mt).BackfillIndexesForTest(ctx, segment+1, build+1))
	require.NoError(t, im.MarkIndexAsDeleted(ctx, collection, []int64{meta.RestartIndexID}))
	installGCViews(t, mt, collection)
	before := advanceGCFrontier(t, mt, collection, 51)
	gc := NewGarbageCollector(mt, nil, GcOption{Cli: mt.ChunkManager, IndexMeta: im})
	t.Cleanup(gc.Close)
	// Both builds belong to segments not yet selected by the loaded view.
	// Publishing a new view during the first removal must not block the second.
	var calls int
	defer mockey.Mock((*GarbageCollector).RemoveObjectFiles).To(func(_ *GarbageCollector, _ context.Context, _ map[string]struct{}, allowed func() bool) error {
		calls++
		if calls == 1 {
			after := advanceGCFrontier(t, mt, collection, 52)
			require.NotEqual(t, before.Version(), after.Version())
		}
		require.True(t, allowed())
		return nil
	}).Build().UnPatch()
	gc.RecycleUnusedSegIndexes(ctx, nil)
	require.Equal(t, 2, calls)
	require.False(t, im.HasBuildInfo(build))
	require.False(t, im.HasBuildInfo(build+1))
}

func TestGCDroppedSegmentKeepsCurrentManifestBuild(t *testing.T) {
	for _, stage := range []string{"after selection", "before scan"} {
		t.Run(stage, func(t *testing.T) {
			ctx := t.Context()
			gc, seg := gcViewFixture(t)
			ref := pinGCView(t, gc.Meta, 3, 3)
			defer ref.Deref()
			record := &model.SegmentIndex{
				CollectionID: 1, PartitionID: 2, SegmentID: 3, IndexID: 4, BuildID: 5,
				IsDeleted: true, IndexVersion: 1, IndexState: commonpb.IndexState_Finished, IndexFileKeys: []string{"key"},
			}
			require.NoError(t, gc.Option.IndexMeta.AddSegmentIndex(ctx, record))
			dropped := seg.Clone()
			dropped.State = commonpb.SegmentState_Dropped
			dropped.ManifestHasIndex = true
			gc.Meta.Segments.SetSegment(3, dropped)
			var original func(*GarbageCollector, int64) (func(), bool)
			guard := mockey.Mock((*GarbageCollector).guardIndexGC).Origin(&original).To(func(gc *GarbageCollector, id int64) (func(), bool) {
				return original(gc, id)
			}).Build()
			defer guard.UnPatch()
			remove := mockey.Mock((*GarbageCollector).RemoveObjectFiles).Return(nil).Build()
			defer remove.UnPatch()
			item := segmentIndexGCItem{summary: model.SummarizeSegmentIndex(record), files: gc.GetAllIndexFilesOfIndex(record)}
			if stage == "after selection" {
				// The real commit returns ErrSegmentNotFound for a retired segment.
				gc.recycleManifestSegmentIndexes(ctx, []segmentIndexGCItem{item})
			} else {
				gc.RecycleUnusedSegIndexes(ctx, nil)
			}
			require.Equal(t, 1, guard.Times(), "must reach the physical deletion check")
			require.Zero(t, remove.Times())
			require.True(t, gc.Option.IndexMeta.HasBuildInfo(5))
			require.True(t, gc.blocksStats(ctx, seg))
			require.True(t, gc.blocksBuild(ctx, 1, 3, 5))
		})
	}
}

func TestGCForwardPinInQueuedDelete(t *testing.T) {
	for _, family := range []string{"stats", "v1", "v3"} {
		for _, mode := range []string{"converged", "lagging"} {
			t.Run(family+"/"+mode, func(t *testing.T) {
				ctx := t.Context()
				gc, seg := gcViewFixture(t)
				before := pinGCView(t, gc.Meta, 3, 3)
				defer before.Deref()
				root := gc.Option.Cli.RootPath()
				file := path.Join(root, common.SegmentIndexV1Path, "1/2/3/5/1/key")
				run := func() { gc.recycleUnusedIndexFilesV1(ctx) }
				switch family {
				case "stats":
					file = path.Join(metautil.BuildTextIndexPrefix(root, 6, 1, 1, 2, 3, 100), "key")
					run = func() { gc.RecycleUnusedTextIndexFiles(ctx, nil) }
				case "v3":
					file = path.Join(root, common.SegmentInsertLogPath, "1/2/3/_index/5/1/key")
					run = func() { gc.RecycleUnusedBinlogFiles(ctx) }
				}
				require.NoError(t, gc.Option.Cli.Write(ctx, file, []byte("orphan")))
				queued, resume, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
				var original func(*GarbageCollector, int64) (func(), bool)
				defer mockey.Mock((*GarbageCollector).guardIndexGC).Origin(&original).To(func(gc *GarbageCollector, id int64) (func(), bool) {
					close(queued)
					<-resume
					return original(gc, id)
				}).Build().UnPatch()
				go func() { defer close(done); run() }()
				unblock := sync.OnceFunc(func() { close(resume); <-done })
				defer unblock()
				select {
				case <-queued:
				case <-done:
					t.Fatal("no queued removal")
				case <-time.After(5 * time.Second):
					t.Fatal("worker did not reach guard")
				}
				after := advanceGCFrontier(t, gc.Meta, 1, 60)
				require.NotEqual(t, before.Version(), after.Version())
				if mode == "lagging" {
					next := seg.Clone()
					next.ManifestPath = packed.MarshalManifestPath(path.Join(root, "insert_log/1/2/3"), 4)
					gc.Meta.Segments.SetSegment(3, next)
				}
				unblock()
				assertGCFiles(t, gc, mode == "lagging", file)
			})
		}
	}
}

func TestGCL0AdvancesAfterVersionGC(t *testing.T) {
	gc, _ := gcViewFixture(t)
	ctx := t.Context()
	old := pinGCView(t, gc.Meta, 3, 3)
	l0 := meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 7, CollectionID: 1, PartitionID: 2, InsertChannel: gcChannel,
		State: commonpb.SegmentState_Dropped, Level: datapb.SegmentLevel_L0, Compacted: true, DmlPosition: &msgpb.MsgPosition{Timestamp: 60},
	})
	require.NoError(t, gc.Meta.AddSegment(ctx, l0))
	advanceGCFrontier(t, gc.Meta, 1, 60)
	require.NoError(t, gc.Meta.DataViewManager.GarbageCollect(ctx, 1, 1))
	gc.RecycleDroppedSegment(ctx, NewGCManifestReadIO(t), 7)
	require.NotNil(t, gc.Meta.GetSegment(ctx, 7))
	old.Deref()
	require.NoError(t, gc.Meta.DataViewManager.GarbageCollect(ctx, 1, 1))
	_, _, abort, err := gc.Meta.DataViewManager.PrepareFlush(ctx, dataview.FlushDataViewEvent{CollectionID: 1})
	require.NoError(t, err)
	defer abort()
	require.True(t, gc.dataViewRetainsL0(l0))
	abort()
	gc.RecycleDroppedSegment(ctx, NewGCManifestReadIO(t), 7)
	require.Nil(t, gc.Meta.GetSegment(ctx, 7))
}

func TestGCManifestProtectionDuringMigration(t *testing.T) {
	ctx := t.Context()
	gc, seg := gcViewFixture(t)
	legacy := seg.Clone()
	legacy.StorageVersion, legacy.ManifestPath = storage.StorageV2, ""
	gc.Meta.Segments.SetSegment(3, legacy)
	ref := pinGCView(t, gc.Meta, 3, 0)
	defer ref.Deref()
	require.True(t, gc.dataViewRetainsSegment(-1, 3))
	require.False(t, gc.dataViewHasLaggingManifest(ctx, 1))
	require.False(t, gc.blocksBuild(ctx, 1, 3, 5))
	gc.Meta.Segments.SetSegment(3, seg)
	require.True(t, gc.blocksBuild(ctx, 1, 3, 5))
	require.True(t, gc.dataViewHasLaggingManifest(ctx, 1))
	invalid := seg.Clone()
	invalid.ManifestPath = "invalid"
	gc.Meta.Segments.SetSegment(3, invalid)
	require.True(t, gc.blocksStats(ctx, seg))
	require.True(t, gc.dataViewHasLaggingManifest(ctx, 1))
	gc.Meta.Segments.DropSegment(3)
	require.True(t, gc.blocksBuild(ctx, 1, 3, 5))
	require.True(t, gc.dataViewHasLaggingManifest(ctx, -1))
	require.False(t, gc.blocksBuild(ctx, 1, 99, 6))
}

func TestV0OrphanChecksLagOnlyAfterOwnerFiltering(t *testing.T) {
	ctx := t.Context()
	gc, _ := gcViewFixture(t)
	root := path.Join(gc.Option.Cli.RootPath(), common.SegmentIndexV0Path) + "/"
	prefix := root + "5/"
	file := prefix + "1/2/3/key"
	require.NoError(t, gc.Option.Cli.Write(ctx, file, []byte("artifact")))
	record := &model.SegmentIndex{
		CollectionID: 1, PartitionID: 2, SegmentID: 3, IndexID: 4, BuildID: 5,
		IndexVersion: 1, IndexState: commonpb.IndexState_Finished, IndexFileKeys: []string{"key"},
	}
	require.NoError(t, gc.Option.IndexMeta.AddSegmentIndex(ctx, record))
	func() {
		check := mockey.Mock((*GarbageCollector).dataViewHasLaggingManifest).Return(true).Build()
		defer check.UnPatch()
		gc.recycleV0Orphans(ctx, root, map[string]int64{prefix: 5})
		require.Zero(t, check.Times())
	}()
	require.NoError(t, gc.Option.IndexMeta.RemoveSegmentIndex(ctx, 5))
	// A lagging version appears after the initial cluster check.
	var guard func(*GarbageCollector, int64) (func(), bool)
	patch := mockey.Mock((*GarbageCollector).guardIndexGC).Origin(&guard).To(func(gc *GarbageCollector, collection int64) (func(), bool) {
		require.EqualValues(t, -1, collection)
		ref := pinGCView(t, gc.Meta, 3, 1)
		t.Cleanup(ref.Deref)
		return guard(gc, collection)
	}).Build()
	defer patch.UnPatch()
	reads := mockey.Mock((*meta.Meta).ReadManifestIndexesWithIO).Return(nil, merr.ErrServiceUnavailable).Build()
	defer reads.UnPatch()
	gc.recycleV0Orphans(ctx, root, map[string]int64{prefix: 5})
	require.Equal(t, 1, patch.Times())
	require.Zero(t, reads.Times())
	assertGCFiles(t, gc, true, file)
}

func TestV0OrphansBatchLagCheck(t *testing.T) {
	ctx := t.Context()
	gc, _ := gcViewFixture(t)
	root := path.Join(gc.Option.Cli.RootPath(), common.SegmentIndexV0Path) + "/"
	candidates := make(map[string]int64, 5)
	files := make([]string, 0, 5)
	for i := int64(10); i < 15; i++ {
		prefix := fmt.Sprintf("%s%d/", root, i)
		file := prefix + "1/2/3/key"
		require.NoError(t, gc.Option.Cli.Write(ctx, file, []byte("orphan")))
		candidates[prefix] = i
		files = append(files, file)
	}

	var origin func(*GarbageCollector, context.Context, int64) bool
	check := mockey.Mock((*GarbageCollector).dataViewHasLaggingManifest).Origin(&origin).To(func(gc *GarbageCollector, ctx context.Context, collectionID int64) bool {
		return origin(gc, ctx, collectionID)
	}).Build()
	defer check.UnPatch()

	gc.recycleV0Orphans(ctx, root, candidates)
	require.Equal(t, 1, check.Times())
	assertGCFiles(t, gc, false, files...)
}
