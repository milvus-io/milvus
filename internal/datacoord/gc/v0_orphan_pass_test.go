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
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/broker"
	"github.com/milvus-io/milvus/internal/datacoord/copysegment"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore"
	metastorekv "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

type countedV0CopyTasks struct {
	copysegment.CopySegmentMeta
	visits int
	before func()
}

func (m *countedV0CopyTasks) GetTaskBy(ctx context.Context, filters ...copysegment.CopySegmentTaskFilter) []copysegment.CopySegmentTask {
	if m.before != nil {
		m.before()
	}
	count := func(copysegment.CopySegmentTask) bool {
		m.visits++
		return true
	}
	return m.CopySegmentMeta.GetTaskBy(ctx, append([]copysegment.CopySegmentTaskFilter{count}, filters...)...)
}

type countedV0Segments struct {
	metacache.MetaStore
	sweeps, visits int
	afterScan      func()
}

func (s *countedV0Segments) GetAllSegments() map[int64]*datapb.SegmentInfo {
	segments := s.MetaStore.GetAllSegments()
	s.sweeps++
	s.visits += len(segments)
	if s.afterScan != nil {
		s.afterScan()
	}
	return segments
}

type v0DirectoryListing struct {
	storage.ChunkManager
	directories []string
	beforeYield func(int)
}

func (c v0DirectoryListing) WalkWithPrefix(ctx context.Context, prefix string, recursive bool, walk storage.ChunkObjectWalkFunc) error {
	if recursive || prefix != c.RootPath()+"/index_files/" {
		return c.ChunkManager.WalkWithPrefix(ctx, prefix, recursive, walk)
	}
	for i, directory := range c.directories {
		if c.beforeYield != nil {
			c.beforeYield(i)
		}
		if !walk(&storage.ChunkObjectInfo{FilePath: directory}) {
			break
		}
	}
	return nil
}

func TestV0RecyclerBoundsOwnerScansDuringMigration(t *testing.T) {
	for _, scale := range []int{1, 2} {
		t.Run(fmt.Sprint(scale), func(t *testing.T) {
			ctx := t.Context()
			const orphanBase, segmentBase, buildBase = 10000, 20000, 30000
			orphanCount, retainedTaskCount, migrations := 128*scale, 256*scale, 16*scale
			root := t.TempDir()
			cm := meta.MetadataOnlyCopyManager{ChunkManager: storage.NewLocalChunkManager(objectstorage.RootPath(root))}
			meta.NewFakeManifestStore(t)
			catalog := metastorekv.NewCatalog(meta.NewMetaMemoryKV(), root, "")
			store := &countedV0Segments{MetaStore: meta.NewMetaStoreWithCollections(catalog, meta.RestartCollID)}
			dm := &index.IndexTestMetas{}
			mt, err := meta.NewMeta(ctx, catalog, cm, store, broker.NewMockBroker(t), index.LoadIndexTestMetas(catalog, dm))
			require.NoError(t, err)
			t.Cleanup(mt.CloseManifestCommitExecutor)

			for id := 0; id < retainedTaskCount; id++ {
				require.NoError(t, catalog.Update(ctx, metastore.SaveCopySegmentTask(&datapb.CopySegmentTask{
					TaskId: int64(id + 1), CollectionId: meta.RestartCollID,
					State:           datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
					CleanupPrefixes: []string{fmt.Sprintf("%s/index_files/%d/1/10/2001/", root, orphanBase+id)},
				})))
			}
			copies, err := copysegment.NewCopySegmentMeta(ctx, catalog, mt, dm.IndexMeta, nil, nil)
			require.NoError(t, err)
			countedCopies := &countedV0CopyTasks{CopySegmentMeta: copies}

			var directories, orphans, retiredAttempts, retained []string
			write := func(buildID, partitionID, segmentID int64, attempt int) string {
				dir := path.Join(root, "index_files", fmt.Sprint(buildID))
				file := path.Join(dir, fmt.Sprintf("%d/%d/%d/artifact", attempt, partitionID, segmentID))
				require.NoError(t, cm.Write(ctx, file, []byte("index bytes")))
				directories = append(directories, dir+"/")
				return file
			}
			for id := range orphanCount {
				orphans = append(orphans, write(int64(orphanBase+id), 10, 2001, 1))
			}
			for id := range migrations {
				index.SeedLegacyBackfillRecord(t, mt, int64(segmentBase+id), int64(buildBase+id))
				buildID := int64(buildBase + id)
				record, ok := dm.IndexMeta.GetIndexJob(buildID)
				require.True(t, ok)
				record.IndexVersion = 2
				require.NoError(t, dm.IndexMeta.AlterSegmentIndexesForTest([]*model.SegmentIndex{record}))
				retained = append(retained, write(buildID, record.PartitionID, record.SegmentID, 2))
				retired := fmt.Sprintf("%s/index_files/%d/1/%d/%d/abandoned", root, buildID, record.PartitionID, record.SegmentID)
				require.NoError(t, cm.Write(ctx, retired, []byte("partial index bytes")))
				retiredAttempts = append(retiredAttempts, retired)
			}
			for id := migrations; id < 256; id++ {
				index.SeedLegacyBackfillRecord(t, mt, int64(segmentBase+id), int64(buildBase+id))
			}

			inspector := index.NewMigrationBackfillInspector(ctx, mt)
			completed := 0
			var lookup func(*index.IndexMeta, int64) (bool, *model.SegmentIndex)
			patch := mockey.Mock((*index.IndexMeta).CheckCleanSegmentIndex).Origin(&lookup).
				To(func(im *index.IndexMeta, id int64) (bool, *model.SegmentIndex) {
					// Leave the first orphan unmodified, then advance publication
					// between each of the next decisions on the old recycler.
					if offset := id - orphanBase - 1; offset == int64(completed) && completed < migrations {
						require.NoError(t, inspector.BackfillIndexesForTest(ctx, segmentBase+offset, buildBase+offset))
						require.False(t, im.HasBuildInfo(buildBase+offset))
						completed++
					}
					return lookup(im, id)
				}).Build()
			defer patch.UnPatch()
			collector := NewGarbageCollector(mt, nil, GcOption{
				Cli: v0DirectoryListing{ChunkManager: cm, directories: directories}, IndexMeta: dm.IndexMeta, CopyMeta: countedCopies,
			})
			t.Cleanup(collector.Close)
			store.sweeps, store.visits = 0, 0
			collector.RecycleUnusedIndexFilesV0(ctx)

			t.Logf("directories=%d copy tasks=%d copy visits=%d segment sweeps=%d segment visits=%d migrations=%d",
				len(directories), retainedTaskCount, countedCopies.visits, store.sweeps, store.visits, completed)
			require.Equal(t, migrations, completed)
			require.Equal(t, retainedTaskCount, countedCopies.visits)
			require.Equal(t, 1, store.sweeps)
			require.Equal(t, 256, store.visits)
			for _, file := range append(orphans, retiredAttempts...) {
				require.NoFileExists(t, file)
			}
			for _, file := range retained {
				data, err := cm.Read(ctx, file)
				require.NoError(t, err)
				require.Equal(t, []byte("index bytes"), data)
			}
		})
	}
}

func TestV0RecyclerFreezesDirectoriesBeforeReadingCopyClaims(t *testing.T) {
	ctx := t.Context()
	mt, dm, err := index.NewMemoryMetaWithIndex(t)
	require.NoError(t, err)
	root := t.TempDir()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	copies, err := copysegment.NewCopySegmentMeta(ctx, mt.Catalog, mt, dm.IndexMeta, nil, nil)
	require.NoError(t, err)
	directories := []string{root + "/index_files/5/", root + "/index_files/51/"}
	orphan, target := directories[0]+"1/10/2001/orphan", directories[1]+"1/10/2001/artifact"
	require.NoError(t, cm.Write(ctx, orphan, []byte("unowned")))
	live := v0DirectoryListing{ChunkManager: cm, directories: directories, beforeYield: func(i int) {
		if i != 1 {
			return
		}
		task := copysegment.CreateTestCopyTask(100, 2001).(*copysegment.Task)
		task.Task.Load().CleanupPrefixes = []string{path.Dir(target) + "/"}
		require.NoError(t, copies.AddTask(ctx, task))
		require.NoError(t, cm.Write(ctx, target, []byte("copy bytes")))
	}}
	// A later dispatch occurs after enumeration and creates a new directory.
	// It is outside the workset captured for this pass.
	late := root + "/index_files/52/1/10/2002/artifact"
	counted := &countedV0CopyTasks{CopySegmentMeta: copies, before: func() {
		task := copysegment.CreateTestCopyTask(100, 2002).(*copysegment.Task)
		task.Task.Load().TaskId++
		task.Task.Load().CleanupPrefixes = []string{path.Dir(late) + "/"}
		require.NoError(t, copies.AddTask(ctx, task))
		require.NoError(t, cm.Write(ctx, late, []byte("late copy bytes")))
	}}
	collector := NewGarbageCollector(mt, nil, GcOption{Cli: live, IndexMeta: dm.IndexMeta, CopyMeta: counted})
	t.Cleanup(collector.Close)
	collector.RecycleUnusedIndexFilesV0(ctx)
	require.NoFileExists(t, orphan)
	data, err := cm.Read(ctx, target)
	require.NoError(t, err)
	require.Equal(t, []byte("copy bytes"), data)
	data, err = cm.Read(ctx, late)
	require.NoError(t, err)
	require.Equal(t, []byte("late copy bytes"), data)
}

type v0LegacyDeletionProgress struct {
	v0DirectoryListing
	listed  int
	deleted int
	after   func(string)
}

func (c *v0LegacyDeletionProgress) WalkWithPrefix(ctx context.Context, prefix string, recursive bool, walk storage.ChunkObjectWalkFunc) error {
	if !recursive {
		return c.v0DirectoryListing.WalkWithPrefix(ctx, prefix, false, walk)
	}
	c.listed++
	err := c.ChunkManager.WalkWithPrefix(ctx, prefix, true, walk)
	c.after(prefix)
	return err
}

func (c *v0LegacyDeletionProgress) MultiRemove(ctx context.Context, keys []string) error {
	c.deleted++
	return c.ChunkManager.MultiRemove(ctx, keys)
}

func TestV0RecyclerDeletesEachClassifiedLegacyDirectory(t *testing.T) {
	ctx := t.Context()
	mt, dm, err := index.NewMemoryMetaWithIndex(t)
	require.NoError(t, err)
	root := t.TempDir()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	copies, err := copysegment.NewCopySegmentMeta(ctx, mt.Catalog, mt, dm.IndexMeta, nil, nil)
	require.NoError(t, err)
	require.NoError(t, copies.AddTask(ctx, copysegment.CreateTestCopyTask(100, 2001)))
	counted := &countedV0CopyTasks{CopySegmentMeta: copies}
	store := &v0LegacyDeletionProgress{v0DirectoryListing: v0DirectoryListing{ChunkManager: cm}}
	const directories, filesPerDirectory = 8, 256
	for id := 1; id <= directories; id++ {
		prefix := fmt.Sprintf("%s/index_files/%d/", root, id)
		store.directories = append(store.directories, prefix)
		for file := range filesPerDirectory {
			require.NoError(t, cm.Write(ctx, fmt.Sprintf("%s1/10/2002/%d", prefix, file), []byte("orphan")))
		}
	}
	var late []string
	store.after = func(prefix string) {
		require.Equal(t, store.listed-1, store.deleted, "reclaim the previous directory before listing the next")
		file := prefix + "1/10/2001/late"
		require.NoError(t, cm.Write(ctx, file, []byte("late copy bytes")))
		late = append(late, file)
	}
	collector := NewGarbageCollector(mt, nil, GcOption{Cli: store, IndexMeta: dm.IndexMeta, CopyMeta: counted})
	t.Cleanup(collector.Close)
	collector.RecycleUnusedIndexFilesV0(ctx)
	require.Equal(t, directories, store.listed)
	require.Equal(t, directories, store.deleted)
	require.Equal(t, 1, counted.visits)
	for _, file := range late {
		require.FileExists(t, file)
	}
	for _, prefix := range store.directories {
		require.NoFileExists(t, prefix+"1/10/2002/0")
	}

	const newBuildID = directories + 1
	prefix := fmt.Sprintf("%s/index_files/%d/", root, newBuildID)
	orphan, target := prefix+"1/10/2002/orphan", prefix+"1/10/2001/artifact"
	require.NoError(t, cm.Write(ctx, orphan, []byte("orphan")))
	store.directories = []string{prefix}
	store.after = func(string) {
		require.NoError(t, cm.Write(ctx, target, []byte("copy bytes")))
		require.NoError(t, dm.IndexMeta.AddSegmentIndex(ctx, &model.SegmentIndex{
			CollectionID: 100, PartitionID: 10, SegmentID: 2001, BuildID: newBuildID, IndexID: 11, IndexVersion: 1,
			IndexState: commonpb.IndexState_Finished, IndexFileKeys: []string{"artifact"},
		}))
	}
	collector.RecycleUnusedIndexFilesV0(ctx)
	require.Equal(t, directories+1, store.listed)
	require.Equal(t, directories, store.deleted, "recheck the installed row after classification")
	require.FileExists(t, orphan)
	data, err := cm.Read(ctx, target)
	require.NoError(t, err)
	require.Equal(t, []byte("copy bytes"), data)
}

func TestV0RecyclerCancellationDiscardsFrozenOrphans(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	root := t.TempDir()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	file := path.Join(root, "index_files/5/1/10/2001/orphan")
	require.NoError(t, cm.Write(ctx, file, []byte("index bytes")))
	catalog := metastorekv.NewCatalog(meta.NewMetaMemoryKV(), root, "")
	store := &countedV0Segments{MetaStore: meta.NewMetaStoreWithCollections(catalog, meta.RestartCollID)}
	dm := &index.IndexTestMetas{}
	mt, err := meta.NewMeta(ctx, catalog, cm, store, broker.NewMockBroker(t), index.LoadIndexTestMetas(catalog, dm))
	require.NoError(t, err)
	t.Cleanup(mt.CloseManifestCommitExecutor)
	collector := NewGarbageCollector(mt, nil, GcOption{Cli: cm, IndexMeta: dm.IndexMeta})
	t.Cleanup(collector.Close)

	store.afterScan = cancel
	collector.RecycleUnusedIndexFilesV0(ctx)
	require.ErrorIs(t, ctx.Err(), context.Canceled)
	data, err := cm.Read(t.Context(), file)
	require.NoError(t, err)
	require.Equal(t, []byte("index bytes"), data)
	store.afterScan = nil
	collector.RecycleUnusedIndexFilesV0(t.Context())
	require.NoFileExists(t, file)
}
