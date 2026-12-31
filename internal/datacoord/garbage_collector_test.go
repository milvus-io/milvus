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
	"os"
	"path"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/datacoord/analyze"
	"github.com/milvus-io/milvus/internal/datacoord/gc"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/snapshot"
	"github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
)

// TestGarbageCollector_recycleDroppedSegments_SnapshotReference tests that segments referenced by snapshots are not garbage collected
func TestGarbageCollector_recycleDroppedSegments_SnapshotReference(t *testing.T) {
	// Setup
	ctx := context.Background()

	// Create storage manager
	cli := storage.NewLocalChunkManager(objectstorage.RootPath("/tmp/test"))

	// Create necessary components
	catalog := &datacoord.Catalog{}
	handler := &ServerHandler{}

	// Mock newSnapshotMeta
	smMeta := &snapshot.SnapshotMeta{}

	// Create meta
	mt := &meta.Meta{
		Catalog:              catalog,
		CompactionProtection: smMeta,
		Segments: &meta.SegmentsInfo{
			Segments: make(map[int64]*meta.SegmentInfo),
		},
		ChannelCPs: meta.NewChannelCps(),
	}
	mt.CompactionProtection = smMeta

	// Create garbage collector
	gcx := gc.NewTestGarbageCollector(mt, handler, gc.GcOption{
		Cli:              cli,
		Enabled:          true,
		CheckInterval:    time.Millisecond * 10,
		ScanInterval:     time.Hour * 7 * 24,
		MissingTolerance: time.Hour * 24,
		DropTolerance:    0, // Set to 0 to immediately consider segments for GC
		SnapshotMeta:     smMeta,
	})

	// Add dropped segments to meta
	droppedSegment1 := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:            1001,
			CollectionID:  100,
			PartitionID:   10,
			State:         commonpb.SegmentState_Dropped,
			DroppedAt:     uint64(time.Now().Add(-time.Hour).UnixNano()),
			InsertChannel: "ch1",
		},
	}
	droppedSegment2 := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:            1002,
			CollectionID:  100,
			PartitionID:   10,
			State:         commonpb.SegmentState_Dropped,
			DroppedAt:     uint64(time.Now().Add(-time.Hour).UnixNano()),
			InsertChannel: "ch1",
		},
	}

	mt.Segments.Segments[1001] = droppedSegment1
	mt.Segments.Segments[1002] = droppedSegment2

	// Setup mocks
	// New O(1) API: IsSegmentGCBlocked encodes both "loaded state" and "is referenced".
	// Block segment 1001; leave 1002 unblocked.
	mock2 := mockey.Mock((*snapshot.SnapshotMeta).IsSegmentGCBlocked).To(
		func(sm *snapshot.SnapshotMeta, collID, segID int64) bool {
			return segID == 1001
		}).Build()
	defer mock2.UnPatch()

	mock3 := mockey.Mock((*ServerHandler).ListLoadedSegments).To(func(h *ServerHandler, ctx context.Context) ([]int64, error) {
		return []int64{}, nil
	}).Build()
	defer mock3.UnPatch()

	mock4 := mockey.Mock((*datacoord.Catalog).ListChannelCheckpoint).To(func(c *datacoord.Catalog, ctx context.Context) (map[string]*msgpb.MsgPosition, error) {
		return map[string]*msgpb.MsgPosition{}, nil
	}).Build()
	defer mock4.UnPatch()

	mock5 := mockey.Mock((*datacoord.Catalog).ListIndexes).To(func(c *datacoord.Catalog, ctx context.Context) ([]*model.Index, error) {
		return []*model.Index{}, nil
	}).Build()
	defer mock5.UnPatch()

	mock6 := mockey.Mock((*datacoord.Catalog).ListSegmentIndexes).To(func(c *datacoord.Catalog, ctx context.Context, collectionID int64) ([]*model.SegmentIndex, error) {
		return []*model.SegmentIndex{}, nil
	}).Build()
	defer mock6.UnPatch()

	mock7 := mockey.Mock((*datacoord.Catalog).ChannelExists).Return(true, nil).Build()
	defer mock7.UnPatch()

	dropSegmentCalled := false
	var droppedSegment *datapb.SegmentInfo
	mock8 := mockey.Mock((*datacoord.Catalog).DropSegment).To(func(c *datacoord.Catalog, ctx context.Context, segment *datapb.SegmentInfo) error {
		dropSegmentCalled = true
		droppedSegment = segment
		return nil
	}).Build()
	defer mock8.UnPatch()

	mock9 := mockey.Mock((*gc.GarbageCollector).RemoveObjectFiles).To(func(gcx *gc.GarbageCollector, ctx context.Context, logs map[string]struct{}) error {
		return nil
	}).Build()
	defer mock9.UnPatch()

	// Execute
	gcx.RecycleDroppedSegments(ctx, nil)

	// Verify
	// Segment 1001 should still exist (not GC'd due to snapshot reference)
	assert.NotNil(t, mt.GetSegment(ctx, 1001))
	// Segment 1002 should be removed (GC'd)
	assert.Nil(t, mt.GetSegment(ctx, 1002))
	assert.True(t, dropSegmentCalled)
	if droppedSegment != nil {
		assert.Equal(t, int64(1002), droppedSegment.ID)
	}
}

// TestGarbageCollector_recycleUnusedSegIndexes_SnapshotReference tests that indexes referenced by snapshots are not garbage collected
func TestGarbageCollector_recycleUnusedSegIndexes_SnapshotReference(t *testing.T) {
	// Setup
	ctx := context.Background()

	// Create storage manager
	cli := storage.NewLocalChunkManager(objectstorage.RootPath("/tmp/test"))

	// Create necessary components
	catalog := &datacoord.Catalog{}
	handler := &ServerHandler{}

	// Mock newSnapshotMeta
	smMeta := &snapshot.SnapshotMeta{}

	// Mock newIndexMeta
	idxMeta := &index.IndexMeta{}

	// Create meta
	im := idxMeta
	sm := smMeta
	mt := &meta.Meta{
		Catalog:              catalog,
		CompactionProtection: smMeta,
		IndexCatalog:         idxMeta,
		Segments: &meta.SegmentsInfo{
			Segments: make(map[int64]*meta.SegmentInfo),
		},
		ChannelCPs: meta.NewChannelCps(),
	}
	mt.CompactionProtection = sm

	// Create garbage collector
	gcx := gc.NewTestGarbageCollector(mt, handler, gc.GcTestDomainOption(&snapshot.SnapshotTestMetas{IndexMeta: im, SnapshotMeta: sm}, gc.GcOption{
		Cli:              cli,
		Enabled:          true,
		CheckInterval:    time.Millisecond * 10,
		ScanInterval:     time.Hour * 7 * 24,
		MissingTolerance: time.Hour * 24,
		DropTolerance:    0,
	}))

	// Create segment indexes
	segIdx1 := &model.SegmentIndex{
		SegmentID:    2001,
		CollectionID: 200,
		PartitionID:  20,
		IndexID:      301,
		BuildID:      401,
		NodeID:       501,
	}
	segIdx2 := &model.SegmentIndex{
		SegmentID:    2002,
		CollectionID: 200,
		PartitionID:  20,
		IndexID:      302,
		BuildID:      402,
		NodeID:       502,
	}

	// Setup mocks
	// New O(1) API: IsBuildIDGCBlocked encodes both "loaded state" and "is referenced".
	// Block buildID 401; leave 402 unblocked.
	mock1 := mockey.Mock((*snapshot.SnapshotMeta).IsBuildIDGCBlocked).To(
		func(sm *snapshot.SnapshotMeta, collID, buildID int64) bool {
			return buildID == 401
		}).Build()
	defer mock1.UnPatch()

	mock2 := mockey.Mock((*datacoord.Catalog).ListSegmentIndexes).To(func(c *datacoord.Catalog, ctx context.Context, collectionID int64) ([]*model.SegmentIndex, error) {
		return []*model.SegmentIndex{segIdx1, segIdx2}, nil
	}).Build()
	defer mock2.UnPatch()

	mock3 := mockey.Mock(mt.GetSegment).To(func(ctx context.Context, segmentID int64) *meta.SegmentInfo {
		return nil // All segments are not found
	}).Build()
	defer mock3.UnPatch()

	mock4 := mockey.Mock((*index.IndexMeta).IsIndexExist).To(func(collID, indexID int64) bool {
		return false
	}).Build()
	defer mock4.UnPatch()

	mock5 := mockey.Mock((*index.IndexMeta).GetAllSegIndexes).To(func() map[int64]*model.SegmentIndex {
		return map[int64]*model.SegmentIndex{
			segIdx1.BuildID: segIdx1,
			segIdx2.BuildID: segIdx2,
		}
	}).Build()
	defer mock5.UnPatch()

	mock6 := mockey.Mock((*gc.GarbageCollector).GetAllIndexFilesOfIndex).To(func(gcx *gc.GarbageCollector, segIdx *model.SegmentIndex) map[string]struct{} {
		return map[string]struct{}{
			fmt.Sprintf("index_%d", segIdx.BuildID): {},
		}
	}).Build()
	defer mock6.UnPatch()

	removeCallCount := 0
	mock7 := mockey.Mock((*gc.GarbageCollector).RemoveObjectFiles).To(func(gcx *gc.GarbageCollector, ctx context.Context, logs map[string]struct{}) error {
		removeCallCount++
		return nil
	}).Build()
	defer mock7.UnPatch()

	removeSegmentIndexCalled := false
	removedBuildID := int64(0)
	mock8 := mockey.Mock((*index.IndexMeta).RemoveSegmentIndex).To(func(ctx context.Context, buildID int64) error {
		removeSegmentIndexCalled = true
		removedBuildID = buildID
		return nil
	}).Build()
	defer mock8.UnPatch()

	// Execute
	gcx.RecycleUnusedSegIndexes(ctx, nil)

	// Verify
	// Only segIdx2 should have its files removed (segIdx1 is protected by snapshot)
	assert.Equal(t, 1, removeCallCount)
	assert.True(t, removeSegmentIndexCalled)
	assert.Equal(t, int64(402), removedBuildID)
}

func TestGarbageCollector_recycleUnusedBinlogFiles_SnapshotReference(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		registered, unloaded bool
	}{
		{name: "referenced", registered: true},
		{name: "unloaded_ref_index", registered: true, unloaded: true},
		{name: "missing_segment"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			cli := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
			mt := &meta.Meta{Segments: meta.NewSegmentsInfo()}
			if tc.registered {
				mt.Segments.SetSegment(1001, meta.NewSegmentInfo(&datapb.SegmentInfo{
					ID: 1001, CollectionID: 100, PartitionID: 10, State: commonpb.SegmentState_Flushed,
				}))
			}
			gcx := gc.NewGarbageCollector(mt, nil, gc.GcOption{Cli: cli, SnapshotMeta: &snapshot.SnapshotMeta{}})
			t.Cleanup(gcx.Close)
			// An unlisted stats log is reclaimable even if its segment exists.
			file := path.Join(cli.RootPath(), common.SegmentStatslogPath, "100/10/1001/101/1")
			require.NoError(t, cli.Write(ctx, file, []byte("data")))
			protected := true
			guard := mockey.Mock((*snapshot.SnapshotMeta).IsSegmentGCBlocked).To(
				func(_ *snapshot.SnapshotMeta, collectionID, segmentID int64) bool {
					if tc.unloaded {
						return protected && collectionID == 100
					}
					return protected && segmentID == 1001
				}).Build()
			defer guard.UnPatch()
			gcx.RecycleUnusedBinlogFiles(ctx)
			require.Positive(t, guard.Times())
			assert.FileExists(t, file)
			protected = false
			gcx.RecycleUnusedBinlogFiles(ctx)
			assert.NoFileExists(t, file)
		})
	}
}

// TestGarbageCollector_recycleUnusedBinlogFiles_V3Orphan tests that V3-layout files whose
// segment was never registered in meta (e.g. output uploaded by a failed sort compaction
// attempt, issue #50962) are recycled after missingTolerance, while files of registered
// V3 segments are still skipped.
func TestGarbageCollector_recycleUnusedBinlogFiles_V3Orphan(t *testing.T) {
	ctx := context.Background()

	cli := storage.NewLocalChunkManager(objectstorage.RootPath("/tmp/test"))

	// Registered V3 segment, its files must be skipped by the orphan scan.
	registered := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             1001,
			CollectionID:   100,
			PartitionID:    10,
			State:          commonpb.SegmentState_Flushed,
			InsertChannel:  "ch1",
			StorageVersion: storage.StorageV3,
		},
	}

	im := &index.IndexMeta{}
	sm := &snapshot.SnapshotMeta{}
	mt := &meta.Meta{
		Catalog:              &datacoord.Catalog{},
		CompactionProtection: &snapshot.SnapshotMeta{},
		IndexCatalog:         &index.IndexMeta{},
		Segments: &meta.SegmentsInfo{
			Segments: map[int64]*meta.SegmentInfo{
				1001: registered,
			},
		},
		ChannelCPs: meta.NewChannelCps(),
	}
	mt.CompactionProtection = sm

	gcx := gc.NewTestGarbageCollector(mt, &ServerHandler{}, gc.GcTestDomainOption(&snapshot.SnapshotTestMetas{IndexMeta: im, SnapshotMeta: sm}, gc.GcOption{
		Cli:              cli,
		Enabled:          true,
		CheckInterval:    time.Millisecond * 10,
		ScanInterval:     time.Hour * 7 * 24,
		MissingTolerance: time.Hour,
		DropTolerance:    time.Hour * 24,
	}))

	var (
		removedMu    sync.Mutex
		removedPaths []string
	)
	mockRemove := mockey.Mock((*storage.LocalChunkManager).Remove).To(func(cm *storage.LocalChunkManager, ctx context.Context, filePath string) error {
		removedMu.Lock()
		defer removedMu.Unlock()
		removedPaths = append(removedPaths, filePath)
		return nil
	}).Build()
	defer mockRemove.UnPatch()

	expired := time.Now().Add(-2 * time.Hour)
	insertPrefix := path.Join(cli.RootPath(), common.SegmentInsertLogPath)
	files := []*storage.ChunkObjectInfo{
		// deep V3 path of the registered segment: skipped
		{FilePath: path.Join(insertPrefix, "100/10/1001/_stats/bloom_filter.100/2001"), ModifyTime: expired},
		// deep V3 path of orphan segment 999 (not in meta), expired: removed
		{FilePath: path.Join(insertPrefix, "100/10/999/_stats/bloom_filter.100/2002"), ModifyTime: expired},
		// data file of the same orphan segment: removed
		{FilePath: path.Join(insertPrefix, "100/10/999/_data/2003_uuid.parquet"), ModifyTime: expired},
		// orphan V3 file still within missingTolerance: kept
		{FilePath: path.Join(insertPrefix, "100/10/998/_stats/bloom_filter.100/2004"), ModifyTime: time.Now()},
	}

	mockWalk := mockey.Mock((*storage.LocalChunkManager).WalkWithPrefix).To(func(cm *storage.LocalChunkManager, ctx context.Context, prefix string, recursive bool, fn storage.ChunkObjectWalkFunc) error {
		if prefix != insertPrefix {
			return nil
		}
		for _, file := range files {
			if !fn(file) {
				break
			}
		}
		return nil
	}).Build()
	defer mockWalk.UnPatch()

	mockIsSegBlocked := mockey.Mock((*snapshot.SnapshotMeta).IsSegmentGCBlocked).Return(false).Build()
	defer mockIsSegBlocked.UnPatch()

	gcx.RecycleUnusedBinlogFiles(ctx)

	assert.ElementsMatch(t, []string{
		path.Join(insertPrefix, "100/10/999/_stats/bloom_filter.100/2002"),
		path.Join(insertPrefix, "100/10/999/_data/2003_uuid.parquet"),
	}, removedPaths)
}

// TestGarbageCollector_recycleDroppedSegments_SnapshotMetaNil tests that GC handles nil snapshotMeta gracefully
func TestGarbageCollector_recycleDroppedSegments_SnapshotMetaNil(t *testing.T) {
	// Setup
	ctx := context.Background()

	// Create storage manager
	cli := storage.NewLocalChunkManager(objectstorage.RootPath("/tmp/test"))

	// Create necessary components
	catalog := &datacoord.Catalog{}
	handler := &ServerHandler{}

	// Create meta with nil snapshotMeta
	var sm *snapshot.SnapshotMeta // nil snapshot meta
	mt := &meta.Meta{
		Catalog:              catalog,
		CompactionProtection: nil, // nil snapshot meta
		Segments: &meta.SegmentsInfo{
			Segments: make(map[int64]*meta.SegmentInfo),
		},
		ChannelCPs: meta.NewChannelCps(),
	}

	// Create garbage collector
	gcx := gc.NewTestGarbageCollector(mt, handler, gc.GcTestDomainOption(&snapshot.SnapshotTestMetas{SnapshotMeta: sm}, gc.GcOption{
		Cli:              cli,
		Enabled:          true,
		CheckInterval:    time.Millisecond * 10,
		ScanInterval:     time.Hour * 7 * 24,
		MissingTolerance: time.Hour * 24,
		DropTolerance:    0, // Set to 0 to immediately consider segments for GC
	}))

	// Add dropped segment to meta
	droppedSegment := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:            1003,
			CollectionID:  100,
			PartitionID:   10,
			State:         commonpb.SegmentState_Dropped,
			DroppedAt:     uint64(time.Now().Add(-time.Hour).UnixNano()),
			InsertChannel: "ch1",
		},
	}

	mt.Segments.Segments[1003] = droppedSegment

	// Setup mocks
	mockListLoadedSegments := mockey.Mock((*ServerHandler).ListLoadedSegments).Return([]int64{}, nil).Build()
	defer mockListLoadedSegments.UnPatch()

	mockListChannelCP := mockey.Mock((*datacoord.Catalog).ListChannelCheckpoint).Return(map[string]*msgpb.MsgPosition{}, nil).Build()
	defer mockListChannelCP.UnPatch()

	mockListIndexes := mockey.Mock((*datacoord.Catalog).ListIndexes).Return([]*model.Index{}, nil).Build()
	defer mockListIndexes.UnPatch()

	mockListSegmentIndexes := mockey.Mock((*datacoord.Catalog).ListSegmentIndexes).Return([]*model.SegmentIndex{}, nil).Build()
	defer mockListSegmentIndexes.UnPatch()

	mockChannelExists := mockey.Mock((*datacoord.Catalog).ChannelExists).Return(true, nil).Build()
	defer mockChannelExists.UnPatch()

	dropSegmentCalled := false
	mockDropSegment := mockey.Mock((*datacoord.Catalog).DropSegment).To(func(c *datacoord.Catalog, ctx context.Context, segment *datapb.SegmentInfo) error {
		dropSegmentCalled = true
		return nil
	}).Build()
	defer mockDropSegment.UnPatch()

	mockRemoveObjectFiles := mockey.Mock((*gc.GarbageCollector).RemoveObjectFiles).Return(nil).Build()
	defer mockRemoveObjectFiles.UnPatch()

	// Execute - should not panic with nil snapshotMeta
	assert.NotPanics(t, func() {
		gcx.RecycleDroppedSegments(ctx, nil)
	})

	// Verify - segment should be dropped (GC'd) since snapshotMeta is nil
	assert.True(t, dropSegmentCalled, "DropSegment should be called")
}

func TestGarbageCollector_recycleUnusedIndexFilesV0_SnapshotReference(t *testing.T) {
	for _, tc := range []struct {
		name         string
		collectionID int64
	}{
		{name: "finished_build", collectionID: 100},
		{name: "missing_build", collectionID: -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			cli := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
			mt := &meta.Meta{Segments: meta.NewSegmentsInfo()}
			im := &index.IndexMeta{SegmentBuildInfo: index.NewSegmentIndexBuildInfo()}
			if tc.collectionID > 0 {
				im.SegmentBuildInfo.Add(&model.SegmentIndex{
					BuildID: 401, CollectionID: tc.collectionID, SegmentID: 1001, PartitionID: 10,
					IndexState: commonpb.IndexState_Finished, IndexVersion: 2, IndexFileKeys: []string{"live"},
				})
			}
			gcx := gc.NewGarbageCollector(mt, nil, gc.GcOption{Cli: cli, IndexMeta: im, SnapshotMeta: &snapshot.SnapshotMeta{}})
			t.Cleanup(gcx.Close)
			file := path.Join(cli.RootPath(), common.SegmentIndexV0Path, "401/1/10/1001/old")
			require.NoError(t, cli.Write(ctx, file, []byte("data")))
			protected := true
			guard := mockey.Mock((*snapshot.SnapshotMeta).IsBuildIDGCBlocked).To(
				func(_ *snapshot.SnapshotMeta, collectionID, buildID int64) bool {
					return protected && collectionID == tc.collectionID && buildID == 401
				}).Build()
			defer guard.UnPatch()
			gcx.RecycleUnusedIndexFilesV0(ctx)
			require.Positive(t, guard.Times())
			assert.FileExists(t, file)
			protected = false
			gcx.RecycleUnusedIndexFilesV0(ctx)
			assert.NoFileExists(t, file)
		})
	}
}

func TestGarbageCollector_recycleUnusedTextIndexFiles_SnapshotReference(t *testing.T) {
	ctx := context.Background()

	// Create segment with TextStatsLogs
	segment := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:            1001,
			CollectionID:  100,
			PartitionID:   10,
			State:         commonpb.SegmentState_Flushed,
			InsertChannel: "ch1",
			TextStatsLogs: map[int64]*datapb.TextIndexStats{
				101: {
					FieldID:    101,
					Version:    2, // Current version
					BuildID:    401,
					Files:      []string{"file1"},
					LogSize:    1024,
					MemorySize: 2048,
				},
			},
		},
	}

	// Create meta
	sm := &snapshot.SnapshotMeta{}
	mt := &meta.Meta{
		Catalog:              &datacoord.Catalog{},
		CompactionProtection: &snapshot.SnapshotMeta{},
		Segments: &meta.SegmentsInfo{
			Segments: map[int64]*meta.SegmentInfo{1001: segment},
		},
		ChannelCPs: meta.NewChannelCps(),
	}
	mt.CompactionProtection = sm

	// Create storage manager
	cli := storage.NewLocalChunkManager(objectstorage.RootPath("/tmp/test"))

	gcx := gc.NewTestGarbageCollector(mt, &ServerHandler{}, gc.GcTestDomainOption(&snapshot.SnapshotTestMetas{SnapshotMeta: sm}, gc.GcOption{
		Cli:              cli,
		Enabled:          true,
		CheckInterval:    time.Millisecond * 10,
		ScanInterval:     time.Hour * 7 * 24,
		MissingTolerance: 0,
		DropTolerance:    time.Hour * 24,
	}))

	// Track Remove calls
	removedFiles := []string{}
	mockRemove := mockey.Mock((*storage.LocalChunkManager).Remove).To(
		func(cm *storage.LocalChunkManager, ctx context.Context, filePath string) error {
			removedFiles = append(removedFiles, filePath)
			return nil
		}).Build()
	defer mockRemove.UnPatch()

	// Mock WalkWithPrefix to simulate text index files. Production builds the prefix via
	// metautil.BuildTextIndexPrefix which uses common.TextIndexPath ("text_log"), so the
	// substring match MUST reference that constant — a human-readable string like
	// "text_index" would silently never match and hide regressions.
	mockWalk := mockey.Mock((*storage.LocalChunkManager).WalkWithPrefix).To(
		func(cm *storage.LocalChunkManager, ctx context.Context, prefix string,
			recursive bool, fn storage.ChunkObjectWalkFunc,
		) error {
			if strings.Contains(prefix, common.TextIndexPath) {
				chunkInfo := &storage.ChunkObjectInfo{
					FilePath:   "gc/text_log/401/1/100/10/1001/101/file1",
					ModifyTime: time.Now().Add(-time.Hour),
				}
				fn(chunkInfo)
			}
			return nil
		}).Build()
	defer mockWalk.UnPatch()

	// New O(1) API: IsSegmentGCBlocked returns true (segment protected by snapshot).
	mockIsSegBlocked := mockey.Mock((*snapshot.SnapshotMeta).IsSegmentGCBlocked).Return(true).Build()
	defer mockIsSegBlocked.UnPatch()

	// Execute
	gcx.RecycleUnusedTextIndexFiles(ctx, nil)

	// Verify - files should NOT be removed
	assert.Empty(t, removedFiles,
		"text index files should not be removed when segment is referenced by snapshot")
}

func TestGarbageCollector_recycleUnusedAnalyzeFiles_StaleVersions(t *testing.T) {
	ctx := context.Background()

	am := &analyze.AnalyzeMeta{
		Ctx: ctx,
		Tasks: map[int64]*indexpb.AnalyzeTask{
			401: {
				TaskID:  401,
				Version: 2,
				State:   indexpb.JobState_JobStateFinished,
			},
		},
	}
	mt := &meta.Meta{
		Catalog: &datacoord.Catalog{},
	}

	cli := storage.NewLocalChunkManager(objectstorage.RootPath("/tmp/test"))

	gcx := gc.NewTestGarbageCollector(mt, &ServerHandler{}, gc.GcTestDomainOption(&snapshot.SnapshotTestMetas{AnalyzeMeta: am}, gc.GcOption{
		Cli:              cli,
		Enabled:          true,
		CheckInterval:    time.Millisecond * 10,
		ScanInterval:     time.Hour * 7 * 24,
		MissingTolerance: 0,
		DropTolerance:    time.Hour * 24,
	}))

	// The non-recursive walk lists the per-task top-level dirs under analyze_stats.
	mockWalk := mockey.Mock((*storage.LocalChunkManager).WalkWithPrefix).To(
		func(cm *storage.LocalChunkManager, ctx context.Context, prefix string,
			recursive bool, fn storage.ChunkObjectWalkFunc,
		) error {
			if strings.Contains(prefix, common.AnalyzeStatsPath) {
				fn(&storage.ChunkObjectInfo{
					FilePath:   path.Join(prefix, "401") + "/",
					ModifyTime: time.Now().Add(-time.Hour),
				})
			}
			return nil
		}).Build()
	defer mockWalk.UnPatch()

	removedPrefixes := []string{}
	mockRemove := mockey.Mock((*storage.LocalChunkManager).RemoveWithPrefix).To(
		func(cm *storage.LocalChunkManager, ctx context.Context, prefix string) error {
			removedPrefixes = append(removedPrefixes, prefix)
			return nil
		}).Build()
	defer mockRemove.UnPatch()

	gcx.RecycleUnusedAnalyzeFiles(ctx, nil)

	// Analyze files are written under analyze_stats/{taskID}/{version}/... — for a
	// finished task at Version=2, exactly the stale versions 0 and 1 under the
	// task's own prefix must be removed, and version 2 must be kept.
	root := path.Join(cli.RootPath(), common.AnalyzeStatsPath) + "/"
	assert.ElementsMatch(t, []string{root + "401/0/", root + "401/1/"}, removedPrefixes)
}

func TestGarbageCollector_recycleUnusedJSONIndexFiles_SnapshotReference(t *testing.T) {
	ctx := context.Background()

	// Create segment with JsonKeyStats
	segment := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:            1002,
			CollectionID:  100,
			PartitionID:   10,
			State:         commonpb.SegmentState_Flushed,
			InsertChannel: "ch1",
			JsonKeyStats: map[int64]*datapb.JsonKeyStats{
				102: {
					FieldID:    102,
					Version:    2,
					BuildID:    402,
					Files:      []string{"json_file1"},
					LogSize:    512,
					MemorySize: 1024,
				},
			},
		},
	}

	// Create meta
	sm := &snapshot.SnapshotMeta{}
	mt := &meta.Meta{
		Catalog:              &datacoord.Catalog{},
		CompactionProtection: &snapshot.SnapshotMeta{},
		Segments: &meta.SegmentsInfo{
			Segments: map[int64]*meta.SegmentInfo{1002: segment},
		},
		ChannelCPs: meta.NewChannelCps(),
	}
	mt.CompactionProtection = sm

	// Create storage manager
	cli := storage.NewLocalChunkManager(objectstorage.RootPath("/tmp/test"))

	gcx := gc.NewTestGarbageCollector(mt, &ServerHandler{}, gc.GcTestDomainOption(&snapshot.SnapshotTestMetas{SnapshotMeta: sm}, gc.GcOption{
		Cli:              cli,
		Enabled:          true,
		CheckInterval:    time.Millisecond * 10,
		ScanInterval:     time.Hour * 7 * 24,
		MissingTolerance: 0,
		DropTolerance:    time.Hour * 24,
	}))

	// Track Remove calls
	removedFiles := []string{}
	mockRemove := mockey.Mock((*storage.LocalChunkManager).Remove).To(
		func(cm *storage.LocalChunkManager, ctx context.Context, filePath string) error {
			removedFiles = append(removedFiles, filePath)
			return nil
		}).Build()
	defer mockRemove.UnPatch()

	// Mock WalkWithPrefix to simulate JSON index files. Production builds the prefix using
	// common.JSONIndexPath ("json_key_index_log"), so the substring match MUST reference
	// that constant — a shorthand like "json_index" would silently never match.
	mockWalk := mockey.Mock((*storage.LocalChunkManager).WalkWithPrefix).To(
		func(cm *storage.LocalChunkManager, ctx context.Context, prefix string,
			recursive bool, fn storage.ChunkObjectWalkFunc,
		) error {
			if strings.Contains(prefix, common.JSONIndexPath) {
				chunkInfo := &storage.ChunkObjectInfo{
					FilePath:   "gc/json_key_index_log/402/1/100/10/1002/102/json_file1",
					ModifyTime: time.Now().Add(-time.Hour),
				}
				fn(chunkInfo)
			}
			return nil
		}).Build()
	defer mockWalk.UnPatch()

	// New O(1) API: IsSegmentGCBlocked returns true (segment protected by snapshot).
	mockIsSegBlocked := mockey.Mock((*snapshot.SnapshotMeta).IsSegmentGCBlocked).Return(true).Build()
	defer mockIsSegBlocked.UnPatch()

	// Execute
	gcx.RecycleUnusedJSONIndexFiles(ctx, nil)

	// Verify - files should NOT be removed
	assert.Empty(t, removedFiles,
		"JSON index files should not be removed when segment is referenced by snapshot")
}

// TestGarbageCollector_recycleUnusedTextIndexFiles_SkipWhenRefIndexNotLoaded tests that text index GC
// is skipped when the unified IsSegmentGCBlocked returns true due to an unloaded RefIndex.
func TestGarbageCollector_recycleUnusedTextIndexFiles_SkipWhenRefIndexNotLoaded(t *testing.T) {
	ctx := context.Background()

	segment := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:            1001,
			CollectionID:  100,
			PartitionID:   10,
			State:         commonpb.SegmentState_Flushed,
			InsertChannel: "ch1",
			TextStatsLogs: map[int64]*datapb.TextIndexStats{
				101: {
					FieldID:    101,
					Version:    2,
					BuildID:    401,
					Files:      []string{"file1"},
					LogSize:    1024,
					MemorySize: 2048,
				},
			},
		},
	}

	sm := &snapshot.SnapshotMeta{}
	mt := &meta.Meta{
		Catalog:              &datacoord.Catalog{},
		CompactionProtection: &snapshot.SnapshotMeta{},
		Segments: &meta.SegmentsInfo{
			Segments: map[int64]*meta.SegmentInfo{1001: segment},
		},
		ChannelCPs: meta.NewChannelCps(),
	}
	mt.CompactionProtection = sm

	cli := storage.NewLocalChunkManager(objectstorage.RootPath("/tmp/test"))

	gcx := gc.NewTestGarbageCollector(mt, &ServerHandler{}, gc.GcTestDomainOption(&snapshot.SnapshotTestMetas{SnapshotMeta: sm}, gc.GcOption{
		Cli:              cli,
		Enabled:          true,
		CheckInterval:    time.Millisecond * 10,
		ScanInterval:     time.Hour * 7 * 24,
		MissingTolerance: 0,
		DropTolerance:    time.Hour * 24,
	}))

	removedFiles := []string{}
	mockRemove := mockey.Mock((*storage.LocalChunkManager).Remove).To(
		func(cm *storage.LocalChunkManager, ctx context.Context, filePath string) error {
			removedFiles = append(removedFiles, filePath)
			return nil
		}).Build()
	defer mockRemove.UnPatch()

	// Substring match references common.TextIndexPath ("text_log") to stay in sync with
	// production metautil.BuildTextIndexPrefix — a shorthand would silently never match.
	mockWalk := mockey.Mock((*storage.LocalChunkManager).WalkWithPrefix).To(
		func(cm *storage.LocalChunkManager, ctx context.Context, prefix string,
			recursive bool, fn storage.ChunkObjectWalkFunc,
		) error {
			if strings.Contains(prefix, common.TextIndexPath) {
				chunkInfo := &storage.ChunkObjectInfo{
					FilePath:   "gc/text_log/401/1/100/10/1001/101/file1",
					ModifyTime: time.Now().Add(-time.Hour),
				}
				fn(chunkInfo)
			}
			return nil
		}).Build()
	defer mockWalk.UnPatch()

	// New O(1) API: IsSegmentGCBlocked returns true due to unloaded RefIndex (fail-closed).
	mockIsSegBlocked := mockey.Mock((*snapshot.SnapshotMeta).IsSegmentGCBlocked).Return(true).Build()
	defer mockIsSegBlocked.UnPatch()

	gcx.RecycleUnusedTextIndexFiles(ctx, nil)

	assert.Empty(t, removedFiles, "text index files should not be removed when RefIndex is not loaded")
}

// TestGarbageCollector_recycleUnusedJSONIndexFiles_SkipWhenRefIndexNotLoaded tests that JSON index GC
// is skipped when the unified IsSegmentGCBlocked returns true due to an unloaded RefIndex.
func TestGarbageCollector_recycleUnusedJSONIndexFiles_SkipWhenRefIndexNotLoaded(t *testing.T) {
	ctx := context.Background()

	segment := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:            1002,
			CollectionID:  100,
			PartitionID:   10,
			State:         commonpb.SegmentState_Flushed,
			InsertChannel: "ch1",
			JsonKeyStats: map[int64]*datapb.JsonKeyStats{
				102: {
					FieldID:    102,
					Version:    2,
					BuildID:    402,
					Files:      []string{"json_file1"},
					LogSize:    512,
					MemorySize: 1024,
				},
			},
		},
	}

	sm := &snapshot.SnapshotMeta{}
	mt := &meta.Meta{
		Catalog:              &datacoord.Catalog{},
		CompactionProtection: &snapshot.SnapshotMeta{},
		Segments: &meta.SegmentsInfo{
			Segments: map[int64]*meta.SegmentInfo{1002: segment},
		},
		ChannelCPs: meta.NewChannelCps(),
	}
	mt.CompactionProtection = sm

	cli := storage.NewLocalChunkManager(objectstorage.RootPath("/tmp/test"))

	gcx := gc.NewTestGarbageCollector(mt, &ServerHandler{}, gc.GcTestDomainOption(&snapshot.SnapshotTestMetas{SnapshotMeta: sm}, gc.GcOption{
		Cli:              cli,
		Enabled:          true,
		CheckInterval:    time.Millisecond * 10,
		ScanInterval:     time.Hour * 7 * 24,
		MissingTolerance: 0,
		DropTolerance:    time.Hour * 24,
	}))

	removedFiles := []string{}
	mockRemove := mockey.Mock((*storage.LocalChunkManager).Remove).To(
		func(cm *storage.LocalChunkManager, ctx context.Context, filePath string) error {
			removedFiles = append(removedFiles, filePath)
			return nil
		}).Build()
	defer mockRemove.UnPatch()

	// Substring match references common.JSONIndexPath ("json_key_index_log") to stay in
	// sync with production — a shorthand like "json_index" would silently never match.
	mockWalk := mockey.Mock((*storage.LocalChunkManager).WalkWithPrefix).To(
		func(cm *storage.LocalChunkManager, ctx context.Context, prefix string,
			recursive bool, fn storage.ChunkObjectWalkFunc,
		) error {
			if strings.Contains(prefix, common.JSONIndexPath) {
				chunkInfo := &storage.ChunkObjectInfo{
					FilePath:   "gc/json_key_index_log/402/1/100/10/1002/102/json_file1",
					ModifyTime: time.Now().Add(-time.Hour),
				}
				fn(chunkInfo)
			}
			return nil
		}).Build()
	defer mockWalk.UnPatch()

	// New O(1) API: IsSegmentGCBlocked returns true due to unloaded RefIndex (fail-closed).
	mockIsSegBlocked := mockey.Mock((*snapshot.SnapshotMeta).IsSegmentGCBlocked).Return(true).Build()
	defer mockIsSegBlocked.UnPatch()

	gcx.RecycleUnusedJSONIndexFiles(ctx, nil)

	assert.Empty(t, removedFiles, "JSON index files should not be removed when RefIndex is not loaded")
}

// TestGarbageCollector_recycleUnusedJSONStatsFiles_SnapshotReference tests that JSON stats files
// are NOT deleted when the segment is referenced by a snapshot.
func TestGarbageCollector_recycleUnusedJSONStatsFiles_SnapshotReference(t *testing.T) {
	ctx := context.Background()

	segment := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:            1002,
			CollectionID:  100,
			PartitionID:   10,
			State:         commonpb.SegmentState_Flushed,
			InsertChannel: "ch1",
			JsonKeyStats: map[int64]*datapb.JsonKeyStats{
				102: {
					FieldID:    102,
					Version:    2,
					BuildID:    402,
					Files:      []string{"json_stats_file1"},
					LogSize:    512,
					MemorySize: 1024,
				},
			},
		},
	}

	sm := &snapshot.SnapshotMeta{}
	mt := &meta.Meta{
		Catalog:              &datacoord.Catalog{},
		CompactionProtection: &snapshot.SnapshotMeta{},
		Segments: &meta.SegmentsInfo{
			Segments: map[int64]*meta.SegmentInfo{1002: segment},
		},
		ChannelCPs: meta.NewChannelCps(),
	}
	mt.CompactionProtection = sm

	cli := storage.NewLocalChunkManager(objectstorage.RootPath("/tmp/test"))

	gcx := gc.NewTestGarbageCollector(mt, &ServerHandler{}, gc.GcTestDomainOption(&snapshot.SnapshotTestMetas{SnapshotMeta: sm}, gc.GcOption{
		Cli:              cli,
		Enabled:          true,
		CheckInterval:    time.Millisecond * 10,
		ScanInterval:     time.Hour * 7 * 24,
		MissingTolerance: 0,
		DropTolerance:    time.Hour * 24,
	}))

	removedFiles := []string{}
	mockRemove := mockey.Mock((*storage.LocalChunkManager).Remove).To(
		func(cm *storage.LocalChunkManager, ctx context.Context, filePath string) error {
			removedFiles = append(removedFiles, filePath)
			return nil
		}).Build()
	defer mockRemove.UnPatch()

	mockWalk := mockey.Mock((*storage.LocalChunkManager).WalkWithPrefix).To(
		func(cm *storage.LocalChunkManager, ctx context.Context, prefix string,
			recursive bool, fn storage.ChunkObjectWalkFunc,
		) error {
			if strings.Contains(prefix, "json_stats") {
				chunkInfo := &storage.ChunkObjectInfo{
					FilePath:   "gc/json_stats/1/402/1/100/10/1002/102/json_stats_file1",
					ModifyTime: time.Now().Add(-time.Hour),
				}
				fn(chunkInfo)
			}
			return nil
		}).Build()
	defer mockWalk.UnPatch()

	// New O(1) API: IsSegmentGCBlocked returns true for the referenced segment.
	mockIsSegBlocked := mockey.Mock((*snapshot.SnapshotMeta).IsSegmentGCBlocked).Return(true).Build()
	defer mockIsSegBlocked.UnPatch()

	gcx.RecycleUnusedJSONStatsFiles(ctx, nil)

	assert.Empty(t, removedFiles,
		"JSON stats files should not be removed when segment is referenced by snapshot")
}

func TestGarbageCollector_recycleUnusedJSONStatsFiles_GlobalFormatPrefixOnce(t *testing.T) {
	ctx := context.Background()
	segments := make(map[int64]*meta.SegmentInfo)
	for segmentID := int64(1); segmentID <= 2; segmentID++ {
		segments[segmentID] = &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:           segmentID,
				CollectionID: 100,
				PartitionID:  10,
				State:        commonpb.SegmentState_Flushed,
				JsonKeyStats: map[int64]*datapb.JsonKeyStats{
					102: {
						FieldID:                102,
						Version:                1,
						JsonKeyStatsDataFormat: 3,
					},
				},
			},
		}
	}

	mt := &meta.Meta{
		Catalog:    &datacoord.Catalog{},
		Segments:   &meta.SegmentsInfo{Segments: segments},
		ChannelCPs: meta.NewChannelCps(),
	}
	cli := storage.NewLocalChunkManager(objectstorage.RootPath("gc"))
	gcx := gc.NewTestGarbageCollector(mt, &ServerHandler{}, gc.GcOption{Cli: cli})

	walkCalls := make(map[string]int)
	mockWalk := mockey.Mock((*storage.LocalChunkManager).WalkWithPrefix).To(
		func(cm *storage.LocalChunkManager, ctx context.Context, prefix string,
			recursive bool, fn storage.ChunkObjectWalkFunc,
		) error {
			walkCalls[prefix]++
			return nil
		}).Build()
	defer mockWalk.UnPatch()

	gcx.RecycleUnusedJSONStatsFiles(ctx, nil)

	assert.Equal(t, map[string]int{
		"gc/json_stats/1/": 1,
		"gc/json_stats/2/": 1,
	}, walkCalls)
}

func TestGarbageCollector_recycleDroppedSegments_V3(t *testing.T) {
	ctx := context.Background()

	cli := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))

	catalog := &datacoord.Catalog{}
	smMeta := &snapshot.SnapshotMeta{}

	sm := smMeta
	m := &meta.Meta{
		Catalog:              catalog,
		CompactionProtection: smMeta,
		Segments: &meta.SegmentsInfo{
			Segments: make(map[int64]*meta.SegmentInfo),
		},
		ChannelCPs: meta.NewChannelCps(),
	}
	m.CompactionProtection = sm

	basePath := path.Join(cli.RootPath(), "insert_log/100/10/2001")
	require.NoError(t, os.MkdirAll(basePath, 0o755))
	completeBasePath := basePath + "/"
	manifestPath := packed.MarshalManifestPath(basePath, 1)

	// V3 dropped segment with ManifestPath and StorageVersion=3
	v3Segment := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             2001,
			CollectionID:   100,
			PartitionID:    10,
			State:          commonpb.SegmentState_Dropped,
			DroppedAt:      uint64(time.Now().Add(-time.Hour).UnixNano()),
			InsertChannel:  "ch1",
			StorageVersion: storage.StorageV3,
			ManifestPath:   manifestPath,
		},
	}

	// V1 dropped segment (no ManifestPath, StorageVersion=0)
	v1Segment := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:            2002,
			CollectionID:  100,
			PartitionID:   10,
			State:         commonpb.SegmentState_Dropped,
			DroppedAt:     uint64(time.Now().Add(-time.Hour).UnixNano()),
			InsertChannel: "ch1",
			Binlogs: []*datapb.FieldBinlog{
				{
					FieldID: 1,
					Binlogs: []*datapb.Binlog{{LogPath: "log1", LogSize: 100}},
				},
			},
		},
	}

	m.Segments.Segments[2001] = v3Segment
	m.Segments.Segments[2002] = v1Segment

	gcx := gc.NewTestGarbageCollector(m, &ServerHandler{}, gc.GcTestDomainOption(&snapshot.SnapshotTestMetas{SnapshotMeta: sm}, gc.GcOption{
		Cli:              cli,
		Enabled:          true,
		CheckInterval:    time.Millisecond * 10,
		ScanInterval:     time.Hour * 7 * 24,
		MissingTolerance: time.Hour * 24,
		DropTolerance:    0,
	}))

	// Track calls
	removeWithPrefixCalled := false
	var removeWithPrefixArg string
	removeObjectFilesCalled := false
	droppedSegmentIDs := []int64{}

	// Snapshot layer transparent: no segment is blocked.
	mockIsSegBlocked := mockey.Mock((*snapshot.SnapshotMeta).IsSegmentGCBlocked).Return(false).Build()
	defer mockIsSegBlocked.UnPatch()
	mockListLoaded := mockey.Mock((*ServerHandler).ListLoadedSegments).Return([]int64{}, nil).Build()
	defer mockListLoaded.UnPatch()
	mockChannelExists := mockey.Mock((*datacoord.Catalog).ChannelExists).Return(true, nil).Build()
	defer mockChannelExists.UnPatch()
	mockDropSegment := mockey.Mock((*datacoord.Catalog).DropSegment).To(func(c *datacoord.Catalog, ctx context.Context, segment *datapb.SegmentInfo) error {
		droppedSegmentIDs = append(droppedSegmentIDs, segment.ID)
		return nil
	}).Build()
	defer mockDropSegment.UnPatch()

	// Mock RemoveWithPrefix for V3 segment
	mockRemoveWithPrefix := mockey.Mock((*storage.LocalChunkManager).RemoveWithPrefix).To(
		func(cm *storage.LocalChunkManager, ctx context.Context, prefix string) error {
			removeWithPrefixCalled = true
			removeWithPrefixArg = prefix
			return nil
		}).Build()
	defer mockRemoveWithPrefix.UnPatch()

	// Mock removeObjectFiles for V1 segment
	mockRemoveObjectFiles := mockey.Mock((*gc.GarbageCollector).RemoveObjectFiles).To(
		func(gcx *gc.GarbageCollector, ctx context.Context, logs map[string]struct{}) error {
			removeObjectFilesCalled = true
			return nil
		}).Build()
	defer mockRemoveObjectFiles.UnPatch()

	gcx.RecycleDroppedSegments(ctx, nil)

	// V3 segment should use RemoveWithPrefix with basePath
	assert.True(t, removeWithPrefixCalled, "V3 segment should use RemoveWithPrefix")
	assert.Equal(t, completeBasePath, removeWithPrefixArg, "RemoveWithPrefix should be called with a complete local path")

	// V1 segment should use removeObjectFiles
	assert.True(t, removeObjectFilesCalled, "V1 segment should use removeObjectFiles")

	// Both segments should be dropped from meta
	assert.Contains(t, droppedSegmentIDs, int64(2001))
	assert.Contains(t, droppedSegmentIDs, int64(2002))
	assert.Nil(t, m.GetSegment(ctx, 2001))
	assert.Nil(t, m.GetSegment(ctx, 2002))
}

func TestGarbageCollector_recycleUnusedBinlogFiles_SkipV3(t *testing.T) {
	ctx := context.Background()

	rootPath := "gc"
	cli := storage.NewLocalChunkManager(objectstorage.RootPath("/tmp/test-gc-v3-orphan"))

	sm := &snapshot.SnapshotMeta{}
	m := &meta.Meta{
		Segments: &meta.SegmentsInfo{
			Segments: make(map[int64]*meta.SegmentInfo),
		},
		ChannelCPs:           meta.NewChannelCps(),
		CompactionProtection: &snapshot.SnapshotMeta{},
	}
	m.CompactionProtection = sm

	// Add a V3 segment to meta
	v3Segment := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             500,
			CollectionID:   1,
			PartitionID:    10,
			State:          commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV3,
			ManifestPath:   packed.MarshalManifestPath(rootPath+"/insert_log/1/10/500", 1),
		},
	}
	m.Segments.Segments[500] = v3Segment

	gcx := gc.NewTestGarbageCollector(m, &ServerHandler{}, gc.GcTestDomainOption(&snapshot.SnapshotTestMetas{SnapshotMeta: sm}, gc.GcOption{
		Cli:              cli,
		Enabled:          true,
		CheckInterval:    time.Millisecond * 10,
		ScanInterval:     time.Hour * 7 * 24,
		MissingTolerance: 0,
		DropTolerance:    0,
	}))

	removedFiles := []string{}

	// Snapshot layer transparent: no segment is blocked.
	mockIsSegBlocked := mockey.Mock((*snapshot.SnapshotMeta).IsSegmentGCBlocked).Return(false).Build()
	defer mockIsSegBlocked.UnPatch()

	// Mock WalkWithPrefix to return V3 files under insert_log
	mockWalk := mockey.Mock((*storage.LocalChunkManager).WalkWithPrefix).To(
		func(cm *storage.LocalChunkManager, ctx context.Context, prefix string,
			recursive bool, fn storage.ChunkObjectWalkFunc,
		) error {
			if strings.Contains(prefix, common.SegmentInsertLogPath) {
				// V3 file that matches 6-part format (ParseSegmentIDByBinlog will succeed)
				fn(&storage.ChunkObjectInfo{
					FilePath:   rootPath + "/insert_log/1/10/500/0/data.parquet",
					ModifyTime: time.Now().Add(-time.Hour),
				})
				// V3 file under _data/ (ParseSegmentIDByBinlog will fail, fallback to parseV3SegmentID)
				fn(&storage.ChunkObjectInfo{
					FilePath:   rootPath + "/insert_log/1/10/500/_data/0_abc.parquet",
					ModifyTime: time.Now().Add(-time.Hour),
				})
				// V3 file under _stats/ (ParseSegmentIDByBinlog will fail)
				fn(&storage.ChunkObjectInfo{
					FilePath:   rootPath + "/insert_log/1/10/500/_stats/bloom_filter.101/42",
					ModifyTime: time.Now().Add(-time.Hour),
				})
				// V3 file under _delta/ (ParseSegmentIDByBinlog will fail)
				fn(&storage.ChunkObjectInfo{
					FilePath:   rootPath + "/insert_log/1/10/500/_delta/501",
					ModifyTime: time.Now().Add(-time.Hour),
				})
				// V3 file under _metadata/ (ParseSegmentIDByBinlog will fail)
				fn(&storage.ChunkObjectInfo{
					FilePath:   rootPath + "/insert_log/1/10/500/_metadata/manifest-1.avro",
					ModifyTime: time.Now().Add(-time.Hour),
				})
			}
			return nil
		}).Build()
	defer mockWalk.UnPatch()

	mockRemove := mockey.Mock((*storage.LocalChunkManager).Remove).To(
		func(cm *storage.LocalChunkManager, ctx context.Context, filePath string) error {
			removedFiles = append(removedFiles, filePath)
			return nil
		}).Build()
	defer mockRemove.UnPatch()

	gcx.RecycleUnusedBinlogFiles(ctx)

	// None of the V3 files should be removed — they are managed by loon
	assert.Empty(t, removedFiles, "V3 segment files should not be removed by orphan scan")
}

func TestGarbageCollector_recycleUnusedBinlogFiles_TextAndJSONStats(t *testing.T) {
	ctx := context.Background()

	segment := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:            1003,
			CollectionID:  100,
			PartitionID:   10,
			State:         commonpb.SegmentState_Flushed,
			InsertChannel: "ch1",
			TextStatsLogs: map[int64]*datapb.TextIndexStats{
				101: {
					FieldID: 101,
					Version: 1,
					BuildID: 501,
					Files:   []string{"text_file_keep"},
				},
			},
			JsonKeyStats: map[int64]*datapb.JsonKeyStats{
				102: {
					FieldID:                102,
					Version:                1,
					BuildID:                502,
					Files:                  []string{"json_file_keep"},
					JsonKeyStatsDataFormat: 1,
				},
				103: {
					FieldID:                103,
					Version:                1,
					BuildID:                503,
					Files:                  []string{"shared_key_index/json_file_keep"},
					JsonKeyStatsDataFormat: 3,
				},
			},
		},
	}

	im := &index.IndexMeta{}
	sm := &snapshot.SnapshotMeta{}
	mt := &meta.Meta{
		Catalog:              &datacoord.Catalog{},
		CompactionProtection: &snapshot.SnapshotMeta{},
		IndexCatalog:         &index.IndexMeta{},
		Segments: &meta.SegmentsInfo{
			Segments: map[int64]*meta.SegmentInfo{1003: segment},
		},
		ChannelCPs: meta.NewChannelCps(),
	}
	mt.CompactionProtection = sm

	cli := storage.NewLocalChunkManager(objectstorage.RootPath("gc"))
	gcx := gc.NewTestGarbageCollector(mt, &ServerHandler{}, gc.GcTestDomainOption(&snapshot.SnapshotTestMetas{IndexMeta: im, SnapshotMeta: sm}, gc.GcOption{
		Cli:              cli,
		Enabled:          true,
		CheckInterval:    time.Millisecond * 10,
		ScanInterval:     time.Hour * 7 * 24,
		MissingTolerance: 0,
		DropTolerance:    time.Hour * 24,
	}))

	removedFiles := []string{}
	mockRemove := mockey.Mock((*storage.LocalChunkManager).Remove).To(
		func(cm *storage.LocalChunkManager, ctx context.Context, filePath string) error {
			removedFiles = append(removedFiles, filePath)
			return nil
		}).Build()
	defer mockRemove.UnPatch()

	mockWalk := mockey.Mock((*storage.LocalChunkManager).WalkWithPrefix).To(
		func(cm *storage.LocalChunkManager, ctx context.Context, prefix string, recursive bool, fn storage.ChunkObjectWalkFunc) error {
			switch {
			case strings.Contains(prefix, common.TextIndexPath):
				fn(&storage.ChunkObjectInfo{FilePath: "gc/text_log/501/1/100/10/1003/101/text_file_keep", ModifyTime: time.Now().Add(-time.Hour)})
				fn(&storage.ChunkObjectInfo{FilePath: "gc/text_log/501/1/100/10/1003/101/text_file_gc", ModifyTime: time.Now().Add(-time.Hour)})
			case strings.Contains(prefix, common.JSONStatsPath):
				fn(&storage.ChunkObjectInfo{FilePath: "gc/json_stats/3/503/1/100/10/1003/103/shared_key_index/json_file_keep", ModifyTime: time.Now().Add(-time.Hour)})
				fn(&storage.ChunkObjectInfo{FilePath: "gc/json_stats/3/503/1/100/10/1003/103/shared_key_index/json_file_gc", ModifyTime: time.Now().Add(-time.Hour)})
			case strings.Contains(prefix, common.JSONIndexPath):
				fn(&storage.ChunkObjectInfo{FilePath: "gc/json_key_index_log/502/1/100/10/1003/102/json_file_keep", ModifyTime: time.Now().Add(-time.Hour)})
				fn(&storage.ChunkObjectInfo{FilePath: "gc/json_key_index_log/502/1/100/10/1003/102/json_file_gc", ModifyTime: time.Now().Add(-time.Hour)})
			}
			return nil
		}).Build()
	defer mockWalk.UnPatch()

	gcx.RecycleUnusedBinlogFiles(ctx)

	assert.ElementsMatch(t, []string{
		"gc/text_log/501/1/100/10/1003/101/text_file_gc",
		"gc/json_stats/3/503/1/100/10/1003/103/shared_key_index/json_file_gc",
		"gc/json_key_index_log/502/1/100/10/1003/102/json_file_gc",
	}, removedFiles)
}

func TestGarbageCollector_recycleUnusedBinlogFiles_TextAndJSONStats_SegmentNil(t *testing.T) {
	ctx := context.Background()

	im := &index.IndexMeta{}
	sm := &snapshot.SnapshotMeta{}
	mt := &meta.Meta{
		Catalog:              &datacoord.Catalog{},
		CompactionProtection: &snapshot.SnapshotMeta{},
		IndexCatalog:         &index.IndexMeta{},
		Segments: &meta.SegmentsInfo{
			Segments: map[int64]*meta.SegmentInfo{},
		},
		ChannelCPs: meta.NewChannelCps(),
	}
	mt.CompactionProtection = sm

	cli := storage.NewLocalChunkManager(objectstorage.RootPath("gc"))
	gcx := gc.NewTestGarbageCollector(mt, &ServerHandler{}, gc.GcTestDomainOption(&snapshot.SnapshotTestMetas{IndexMeta: im, SnapshotMeta: sm}, gc.GcOption{
		Cli:              cli,
		Enabled:          true,
		CheckInterval:    time.Millisecond * 10,
		ScanInterval:     time.Hour * 7 * 24,
		MissingTolerance: 0,
		DropTolerance:    time.Hour * 24,
	}))

	removedFiles := []string{}
	mockRemove := mockey.Mock((*storage.LocalChunkManager).Remove).To(
		func(cm *storage.LocalChunkManager, ctx context.Context, filePath string) error {
			removedFiles = append(removedFiles, filePath)
			return nil
		}).Build()
	defer mockRemove.UnPatch()

	mockWalk := mockey.Mock((*storage.LocalChunkManager).WalkWithPrefix).To(
		func(cm *storage.LocalChunkManager, ctx context.Context, prefix string, recursive bool, fn storage.ChunkObjectWalkFunc) error {
			switch {
			case strings.Contains(prefix, common.TextIndexPath):
				fn(&storage.ChunkObjectInfo{FilePath: "gc/text_log/501/1/100/10/1003/101/text_file_gc", ModifyTime: time.Now().Add(-time.Hour)})
			case strings.Contains(prefix, common.JSONStatsPath):
				fn(&storage.ChunkObjectInfo{FilePath: "gc/json_stats/3/503/1/100/10/1003/103/shared_key_index/json_file_gc", ModifyTime: time.Now().Add(-time.Hour)})
			case strings.Contains(prefix, common.JSONIndexPath):
				fn(&storage.ChunkObjectInfo{FilePath: "gc/json_key_index_log/502/1/100/10/1003/102/json_file_gc", ModifyTime: time.Now().Add(-time.Hour)})
			}
			return nil
		}).Build()
	defer mockWalk.UnPatch()

	gcx.RecycleUnusedBinlogFiles(ctx)

	assert.ElementsMatch(t, []string{
		"gc/text_log/501/1/100/10/1003/101/text_file_gc",
		"gc/json_stats/3/503/1/100/10/1003/103/shared_key_index/json_file_gc",
		"gc/json_key_index_log/502/1/100/10/1003/102/json_file_gc",
	}, removedFiles)
}
