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

package index

import (
	"context"
	"math/rand"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore"
	mocks2 "github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	taskcommon "github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/lock"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestIndexInspector_inspect(t *testing.T) {
	t.Run("normal test", func(t *testing.T) {
		ctx := context.Background()
		notifyChan := make(chan int64, 1)
		scheduler := task.NewMockGlobalScheduler(t)
		alloc := allocator.NewMockAllocator(t)
		handler := meta.NewNMockHandler(t)
		storage := mocks.NewChunkManager(t)
		versionManager := NewIndexEngineVersionManager()
		catalog := mocks2.NewGenericCatalog(t)

		store := metacache.NewMetaStore(nil)
		im := &IndexMeta{
			KeyLock:          lock.NewKeyLock[UniqueID](),
			Catalog:          catalog,
			SegmentBuildInfo: NewSegmentIndexBuildInfo(),
			Indexes:          make(map[UniqueID]map[UniqueID]*model.Index),
			SegmentIndexes:   typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
		}
		mt := &meta.Meta{
			Segments:  meta.NewSegmentsInfo(store),
			MetaStore: store,
		}

		segment := &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:           1,
				CollectionID: 2,
				PartitionID:  3,
				NumOfRows:    3000,
				State:        commonpb.SegmentState_Flushed,
				IsSorted:     true,
				Binlogs: []*datapb.FieldBinlog{
					{FieldID: 101},
				},
			},
		}
		mt.Segments.SetSegment(segment.GetID(), segment)

		im.Indexes[2] = map[UniqueID]*model.Index{
			5: {
				CollectionID: 2,
				FieldID:      101,
				IndexID:      5,
				IndexName:    meta.IndexName,
			},
		}

		inspector := NewIndexInspector(ctx, notifyChan, mt, im, scheduler, alloc, handler, storage, versionManager)

		// Register all expectations before Start(): the inspector goroutine
		// (reloadFromMeta, the ticker, and the notify channel) may invoke the
		// mocks immediately, and a call racing with EXPECT registration hits
		// a no-expectation mock and silently aborts the indexing flow.
		handler.EXPECT().GetCollection(mock.Anything, int64(2)).Return(&meta.CollectionInfo{
			ID: 2,
			Schema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{{FieldID: 101, Name: "f101"}},
			},
		}, nil).Maybe()
		alloc.EXPECT().AllocID(mock.Anything).Return(rand.Int63(), nil)
		catalog.EXPECT().Update(mock.Anything, mocks2.SaveOf(metastore.SegmentIndexType)).Return(nil)
		catalog.EXPECT().Update(mock.Anything, mocks2.SaveOf(metastore.SegmentIndexType)).Return(nil)
		scheduler.EXPECT().Enqueue(mock.Anything).Run(func(_a0 task.Task) {
			err := im.AddSegmentIndex(context.TODO(), &model.SegmentIndex{
				SegmentID: segment.GetID(),
				BuildID:   segment.GetID(),
			})
			assert.NoError(t, err)
			err = im.FinishTask(&workerpb.IndexTaskInfo{
				BuildID: segment.GetID(),
				State:   commonpb.IndexState_Finished,
			})
			assert.NoError(t, err)
		})

		inspector.Start()
		defer inspector.Stop()

		notifyChan <- segment.GetCollectionID()

		assert.Eventually(t, func() bool {
			return !im.IsUnIndexedSegment(segment.GetCollectionID(), segment.GetID())
		}, time.Second*10, time.Millisecond*10)
	})
}

func TestIndexInspector_ReloadFromMeta(t *testing.T) {
	pt := paramtable.Get()
	workerSlotKey := pt.DataNodeCfg.WorkerSlotUnit.Key
	buildParallelKey := pt.DataNodeCfg.BuildParallel.Key
	assert.NoError(t, pt.Save(workerSlotKey, "16"))
	assert.NoError(t, pt.Save(buildParallelKey, "1"))
	defer pt.Reset(workerSlotKey)
	defer pt.Reset(buildParallelKey)

	ctx := context.Background()
	notifyChan := make(chan int64, 1)
	scheduler := task.NewMockGlobalScheduler(t)
	alloc := allocator.NewMockAllocator(t)
	handler := meta.NewNMockHandler(t)
	storage := mocks.NewChunkManager(t)
	versionManager := NewIndexEngineVersionManager()
	catalog := mocks2.NewGenericCatalog(t)

	store := metacache.NewMetaStore(nil)
	im := &IndexMeta{
		KeyLock:          lock.NewKeyLock[UniqueID](),
		Catalog:          catalog,
		SegmentBuildInfo: NewSegmentIndexBuildInfo(),
		Indexes:          make(map[UniqueID]map[UniqueID]*model.Index),
		SegmentIndexes:   typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
	}
	mt := &meta.Meta{
		Segments:  meta.NewSegmentsInfo(store),
		MetaStore: store,
	}

	inspector := NewIndexInspector(ctx, notifyChan, mt, im, scheduler, alloc, handler, storage, versionManager)

	catalog.EXPECT().Update(mock.Anything, mocks2.SaveOf(metastore.SegmentIndexType)).Return(nil)

	seg1 := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:           1,
			CollectionID: 2,
			State:        commonpb.SegmentState_Flushed,
			Binlogs: []*datapb.FieldBinlog{{
				FieldID: 100,
				Binlogs: []*datapb.Binlog{{MemorySize: 200 * 1024 * 1024}},
			}},
		},
	}
	mt.Segments.SetSegment(seg1.ID, seg1)

	segIndex1 := &model.SegmentIndex{
		CollectionID: seg1.CollectionID,
		SegmentID:    seg1.ID,
		IndexID:      3,
		BuildID:      4,
		IndexState:   commonpb.IndexState_Unissued,
	}
	assert.NoError(t, im.AddSegmentIndex(ctx, segIndex1))

	im.Indexes[2] = map[UniqueID]*model.Index{
		3: {
			CollectionID: 2,
			FieldID:      100,
			IndexID:      3,
			IndexName:    meta.IndexName,
			IndexParams: []*commonpb.KeyValuePair{{
				Key: common.IndexTypeKey, Value: "FMINDEX",
			}},
		},
	}

	scheduler.EXPECT().Enqueue(mock.Anything).Run(func(scheduled task.Task) {
		assert.Equal(t, int64(4), scheduled.GetTaskSlot())
	}).Return()
	inspector.reloadFromMeta()
}

// A notification round takes only the notified segments, deduplicated; the
// ticker also takes the pending ones, and a notification supersedes a pending
// retry.
func TestIndexInspector_PopIndexSegments(t *testing.T) {
	inspector := NewIndexInspector(context.Background(), nil, nil, nil, nil, nil, nil, nil, nil)
	inspector.requeuePendingIndexSegments(1, 2)
	inspector.notifyIndexSegments(2, 3, 2)

	assert.ElementsMatch(t, []UniqueID{2, 3}, inspector.popIndexSegments(false))
	assert.ElementsMatch(t, []UniqueID{1}, inspector.popIndexSegments(true))
	assert.Empty(t, inspector.popIndexSegments(true))
}

// Senders must not depend on the create-index loop: with only the forwarder
// running, more segments than the channel holds still go through.
func TestIndexInspector_ForwardBuildIndexChWithoutCreateIndexLoop(t *testing.T) {
	meta.DrainBuildIndexChForTest()
	defer meta.DrainBuildIndexChForTest()

	// The deadline bounds the senders' wait if forwarding regresses.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	inspector := NewIndexInspector(ctx, nil, nil, nil, nil, nil, nil, nil, nil)
	defer inspector.Stop()
	meta.SetBuildIndexConsumerForTest(t, ctx.Done())
	inspector.wg.Add(1)
	go inspector.forwardBuildIndexCh(inspector.ctx)

	total := 2 * cap(meta.GetBuildIndexChSingleton())
	meta.NotifySegmentIndexBuild(lo.RangeFrom(UniqueID(0), total)...)

	got := typeutil.NewUniqueSet()
	assert.Eventually(t, func() bool {
		got.Insert(inspector.popIndexSegments(false)...)
		return got.Len() == total
	}, 5*time.Second, 10*time.Millisecond)
	assert.Len(t, inspector.notifiedIndexSegsCh, 1, "forwarding must wake the create-index loop")
}

// A segment that appears after Start is indexed through its notification alone,
// while the segment the startup scan left pending waits for the ticker: the
// tick/reconcile intervals are far beyond the wait below, and the mocks allow a
// single index task.
func TestIndexInspector_StartIndexesNotifiedSegment(t *testing.T) {
	meta.DrainBuildIndexChForTest()
	defer meta.DrainBuildIndexChForTest()
	interval := &Params.DataCoordCfg.TaskCheckInterval
	defer interval.SwapTempValue(interval.SwapTempValue("60"))

	ctx := context.Background()
	const (
		collID       = UniqueID(12)
		segID        = UniqueID(32)
		pendingSegID = UniqueID(33)
		fieldID      = UniqueID(101)
		indexID      = UniqueID(42)
	)
	newFlushedSegment := func(id UniqueID) *meta.SegmentInfo {
		return &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID:           id,
			CollectionID: collID,
			NumOfRows:    1024,
			State:        commonpb.SegmentState_Flushed,
			IsSorted:     true,
			Binlogs:      []*datapb.FieldBinlog{{FieldID: fieldID}},
		}}
	}
	scheduler := task.NewMockGlobalScheduler(t)
	alloc := allocator.NewMockAllocator(t)
	handler := meta.NewNMockHandler(t)
	catalog := mocks2.NewGenericCatalog(t)
	ms := metacache.NewMetaStore(nil)
	im := CreateTestIndexMeta(t, collID, map[int64]*model.Index{
		indexID: {CollectionID: collID, FieldID: fieldID, IndexID: indexID, IndexName: "default_idx"},
	}, catalog)
	m := &meta.Meta{
		Segments:     meta.NewSegmentsInfo(ms),
		MetaStore:    ms,
		IndexCatalog: im,
	}
	m.Segments.SetSegment(pendingSegID, newFlushedSegment(pendingSegID))
	handler.EXPECT().GetCollection(mock.Anything, collID).Return(&meta.CollectionInfo{
		ID:     collID,
		Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: fieldID, Name: "f101"}}},
	}, nil).Once()
	alloc.EXPECT().AllocID(mock.Anything).Return(1, nil).Once()
	catalog.EXPECT().Update(mock.Anything, mocks2.SaveOf(metastore.SegmentIndexType)).Return(nil).Once()
	scheduler.EXPECT().Enqueue(mock.Anything).Return().Once()

	inspector := NewIndexInspector(ctx, make(chan int64, 1), m, im, scheduler, alloc, handler, mocks.NewChunkManager(t), NewIndexEngineVersionManager())
	inspector.Start()
	defer inspector.Stop()
	// The loop queues the unindexed segments before its first round.
	assert.Eventually(t, func() bool {
		inspector.pendingIndexMu.Lock()
		defer inspector.pendingIndexMu.Unlock()
		return inspector.pendingIndexSegs.Contain(pendingSegID)
	}, 5*time.Second, 10*time.Millisecond)

	m.Segments.SetSegment(segID, newFlushedSegment(segID))
	meta.NotifySegmentIndexBuild(segID)

	assert.Eventually(t, func() bool {
		return !im.IsUnIndexedSegment(collID, segID)
	}, 5*time.Second, 10*time.Millisecond)
	assert.True(t, im.IsUnIndexedSegment(collID, pendingSegID))
	assert.ElementsMatch(t, []UniqueID{pendingSegID}, inspector.popIndexSegments(true))
}

func TestIndexInspector_ProcessIndexSegmentsRequeuesStillUnindexedSegment(t *testing.T) {
	ctx := context.Background()
	const (
		collID  = UniqueID(10)
		partID  = UniqueID(20)
		segID   = UniqueID(30)
		indexID = UniqueID(40)
	)

	ms := metacache.NewMetaStore(nil)
	im := &IndexMeta{
		SegmentBuildInfo: NewSegmentIndexBuildInfo(),
		Indexes: map[UniqueID]map[UniqueID]*model.Index{
			collID: {
				indexID: {
					CollectionID: collID,
					FieldID:      102,
					IndexID:      indexID,
					IndexName:    "bm25_idx",
				},
			},
		},
		SegmentIndexes: typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
	}
	m := &meta.Meta{
		Segments:     meta.NewSegmentsInfo(ms),
		MetaStore:    ms,
		IndexCatalog: im,
	}
	ms.PutCollection(&meta.CollectionInfo{
		ID: collID,
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64},
				{FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar},
				{FieldID: 102, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector},
			},
			Functions: []*schemapb.FunctionSchema{
				{Name: "bm25_fn", OutputFieldIds: []int64{102}},
			},
		},
	})
	m.Segments.SetSegment(segID, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
		ID:           segID,
		CollectionID: collID,
		PartitionID:  partID,
		State:        commonpb.SegmentState_Flushed,
		IsSorted:     true,
		Binlogs: []*datapb.FieldBinlog{
			{FieldID: 0, ChildFields: []int64{100, 101}},
		},
	}})

	handler := meta.NewNMockHandler(t)
	handler.EXPECT().GetCollection(mock.Anything, collID).
		Return(nil, errors.New("mock rootcoord unreachable")).Once()
	inspector := NewIndexInspector(ctx, nil, m, im, nil, nil, handler, nil, nil)
	inspector.notifyIndexSegments(segID)

	inspector.processIndexSegments(ctx, false)

	assert.Empty(t, inspector.popIndexSegments(false), "a deferred segment must not ride on notifications")
	assert.ElementsMatch(t, []UniqueID{segID}, inspector.popIndexSegments(true))
}

func TestIndexInspector_ProcessIndexSegmentsCreatesIndex(t *testing.T) {
	ctx := context.Background()
	const (
		collID  = UniqueID(11)
		partID  = UniqueID(21)
		segID   = UniqueID(31)
		fieldID = UniqueID(101)
		indexID = UniqueID(41)
		buildID = UniqueID(51)
	)

	scheduler := task.NewMockGlobalScheduler(t)
	alloc := allocator.NewMockAllocator(t)
	handler := meta.NewNMockHandler(t)
	storageCli := mocks.NewChunkManager(t)
	versionManager := NewIndexEngineVersionManager()
	catalog := mocks2.NewGenericCatalog(t)
	ms := metacache.NewMetaStore(nil)
	im := &IndexMeta{
		KeyLock:          lock.NewKeyLock[UniqueID](),
		Catalog:          catalog,
		SegmentBuildInfo: NewSegmentIndexBuildInfo(),
		Indexes: map[UniqueID]map[UniqueID]*model.Index{
			collID: {
				indexID: {
					CollectionID: collID,
					FieldID:      fieldID,
					IndexID:      indexID,
					IndexName:    "default_idx",
				},
			},
		},
		SegmentIndexes: typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
	}
	m := &meta.Meta{
		Segments:     meta.NewSegmentsInfo(ms),
		MetaStore:    ms,
		IndexCatalog: im,
	}
	m.Segments.SetSegment(segID, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
		ID:           segID,
		CollectionID: collID,
		PartitionID:  partID,
		NumOfRows:    1024,
		State:        commonpb.SegmentState_Flushed,
		IsSorted:     true,
		Binlogs: []*datapb.FieldBinlog{
			{FieldID: fieldID},
		},
	}})

	inspector := NewIndexInspector(ctx, make(chan int64, 1), m, im, scheduler, alloc, handler, storageCli, versionManager)
	inspector.notifyIndexSegments(segID)
	handler.EXPECT().GetCollection(mock.Anything, collID).Return(&meta.CollectionInfo{
		ID: collID,
		Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
			{FieldID: fieldID, Name: "f101"},
		}},
	}, nil).Once()
	alloc.EXPECT().AllocID(mock.Anything).Return(buildID, nil).Once()
	catalog.EXPECT().Update(mock.Anything, mocks2.SaveOf(metastore.SegmentIndexType)).Return(nil).Once()
	scheduler.EXPECT().Enqueue(mock.Anything).Return().Once()

	inspector.processIndexSegments(ctx, false)

	assert.Empty(t, inspector.popIndexSegments(true))
	assert.Contains(t, im.GetSegmentIndexTasks(collID, segID), indexID)
}

func TestIndexInspector_ReloadFromMetaEnqueuesResumableBuilds(t *testing.T) {
	const (
		collID         = UniqueID(2)
		otherCollID    = UniqueID(3)
		vecFieldID     = UniqueID(101)
		scalarFieldID  = UniqueID(102)
		vecIndexID     = UniqueID(10)
		scalarIndexID  = UniqueID(11)
		deletedIndexID = UniqueID(12)
		removedIndexID = UniqueID(13) // its builds outlive the field index
		numRows        = int64(1000)
	)
	vecIndexParams := []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "HNSW"}}
	scalarIndexParams := []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "INVERTED"}}
	m := meta.NewEmptyTestMeta()
	im := NewSegmentIndexMeta(nil)
	im.Indexes[collID] = map[UniqueID]*model.Index{
		vecIndexID:     {CollectionID: collID, FieldID: vecFieldID, IndexID: vecIndexID, IndexParams: vecIndexParams},
		scalarIndexID:  {CollectionID: collID, FieldID: scalarFieldID, IndexID: scalarIndexID, IndexParams: scalarIndexParams},
		deletedIndexID: {CollectionID: collID, FieldID: scalarFieldID, IndexID: deletedIndexID, IsDeleted: true},
	}
	// Every segment has these field sizes, so the slot of a build follows from
	// its index, and the two indexes have different slots.
	binlogs := []*datapb.FieldBinlog{
		{FieldID: vecFieldID, Binlogs: []*datapb.Binlog{{MemorySize: 300 << 20}}},
		{FieldID: scalarFieldID, Binlogs: []*datapb.Binlog{{MemorySize: 20 << 20}}},
	}
	wantSlot := map[UniqueID]int64{
		vecIndexID:    CalculateIndexTaskSlot(300<<20, numRows, vecIndexParams),
		scalarIndexID: CalculateIndexTaskSlot(20<<20, numRows, scalarIndexParams),
	}
	assert.NotEqual(t, wantSlot[vecIndexID], wantSlot[scalarIndexID])
	addSegment := func(segID, collectionID UniqueID, state commonpb.SegmentState) {
		m.Segments.SetSegment(segID, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: segID, CollectionID: collectionID, PartitionID: 1, NumOfRows: numRows, State: state, Binlogs: binlogs,
		}})
	}
	buildID := UniqueID(1000)
	addBuild := func(segID, collectionID, indexID UniqueID, state commonpb.IndexState, deleted bool) UniqueID {
		buildID++
		im.updateSegmentIndex(&model.SegmentIndex{
			SegmentID: segID, CollectionID: collectionID, PartitionID: 1, NumRows: numRows,
			IndexID: indexID, BuildID: buildID, IndexState: state, IsDeleted: deleted,
		})
		return buildID
	}

	want := make(map[UniqueID]UniqueID) // build ID -> index ID
	segID := UniqueID(100)
	for _, segmentCase := range []struct {
		inMeta bool
		state  commonpb.SegmentState
	}{
		{inMeta: true, state: commonpb.SegmentState_Flushed},
		// Segments still in meta resume their builds whatever their state.
		{inMeta: true, state: commonpb.SegmentState_Dropped},
		{inMeta: true, state: commonpb.SegmentState_Growing},
		{inMeta: false},
	} {
		for state := range commonpb.IndexState_name {
			for _, deleted := range []bool{false, true} {
				segID++
				if segmentCase.inMeta {
					addSegment(segID, collID, segmentCase.state)
				}
				indexState := commonpb.IndexState(state)
				resumable := indexState == commonpb.IndexState_Unissued ||
					indexState == commonpb.IndexState_InProgress || indexState == commonpb.IndexState_Retry
				for _, indexID := range []UniqueID{vecIndexID, scalarIndexID, deletedIndexID, removedIndexID} {
					built := addBuild(segID, collID, indexID, indexState, deleted)
					if segmentCase.inMeta && resumable && !deleted {
						want[built] = indexID
					}
				}
			}
		}
	}
	// A build is matched with the field indexes of its segment's collection,
	// not of the collection it records.
	segID++
	addSegment(segID, collID, commonpb.SegmentState_Flushed)
	want[addBuild(segID, 0, vecIndexID, commonpb.IndexState_Unissued, false)] = vecIndexID
	segID++
	addSegment(segID, otherCollID, commonpb.SegmentState_Flushed)
	addBuild(segID, collID, vecIndexID, commonpb.IndexState_Unissued, false)

	got := make(map[UniqueID]*indexBuildTask)
	scheduler := task.NewMockGlobalScheduler(t)
	scheduler.EXPECT().Enqueue(mock.Anything).Run(func(enqueued task.Task) {
		buildTask := enqueued.(*indexBuildTask)
		got[buildTask.BuildID] = buildTask
	}).Maybe()
	NewIndexInspector(context.Background(), nil, m, im, scheduler, nil, nil, nil, nil).reloadFromMeta()

	assert.Len(t, want, 37)
	assert.ElementsMatch(t, lo.Keys(want), lo.Keys(got))
	for id, buildTask := range got {
		// A task owns a clone of the resident build.
		resident, _ := im.SegmentBuildInfo.Get(id)
		assert.Equal(t, model.CloneSegmentIndex(resident), buildTask.SegmentIndex)
		assert.NotSame(t, resident, buildTask.SegmentIndex)
		if slot, liveIndex := wantSlot[want[id]]; liveIndex {
			assert.Equal(t, slot, buildTask.GetTaskSlot())
		}
	}
}

func TestIndexInspector_StartRequeuesUnindexedSegments(t *testing.T) {
	// No round runs during the test (long interval, drained event channels),
	// so the pending segments are the ones the loop queued when it started.
	paramtable.Get().Save(paramtable.Get().DataCoordCfg.TaskCheckInterval.Key, "3600")
	defer paramtable.Get().Reset(paramtable.Get().DataCoordCfg.TaskCheckInterval.Key)
	meta.DrainBuildIndexChForTest()
	defer meta.DrainBuildIndexChForTest()

	const (
		collID    = UniqueID(2)
		indexID   = UniqueID(10)
		unindexed = UniqueID(100)
		indexed   = UniqueID(101)
	)
	m := meta.NewEmptyTestMeta()
	im := NewSegmentIndexMeta(nil)
	im.Indexes[collID] = map[UniqueID]*model.Index{indexID: {CollectionID: collID, FieldID: 101, IndexID: indexID}}
	for _, segID := range []UniqueID{unindexed, indexed} {
		m.Segments.SetSegment(segID, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: segID, CollectionID: collID, State: commonpb.SegmentState_Flushed, IsSorted: true, Level: datapb.SegmentLevel_L1,
		}})
	}
	im.updateSegmentIndex(&model.SegmentIndex{
		SegmentID: indexed, CollectionID: collID, IndexID: indexID, BuildID: 1, IndexState: commonpb.IndexState_Finished,
	})

	// Should a round run anyway, it defers the build instead of creating one.
	handler := meta.NewNMockHandler(t)
	handler.EXPECT().GetCollection(mock.Anything, mock.Anything).Return(nil, errors.New("mock schema unavailable")).Maybe()
	inspector := NewIndexInspector(context.Background(), make(chan int64, 1), m, im, task.NewMockGlobalScheduler(t), nil, handler, nil, nil)
	inspector.Start()
	defer inspector.Stop()

	var pending []UniqueID
	assert.Eventually(t, func() bool {
		pending = append(pending, inspector.popIndexSegments(true)...)
		return len(pending) > 0
	}, 10*time.Second, 10*time.Millisecond)
	assert.ElementsMatch(t, []UniqueID{unindexed}, pending)
}

func TestIndexInspector_CreateIndexForSegment_FMIndexUsesMemoryBasedSlots(t *testing.T) {
	for _, tc := range []struct {
		name           string
		manifestWrites bool
		backfill       string
		storageVersion int64
		expected       int32
	}{
		{"v3 manifest with backfill disabled", true, "false", 3, 2},
		{"v3 manifest with backfill enabled", true, "true", 3, 2},
		{"v3 legacy with backfill disabled", false, "false", 3, 0},
		{"v3 legacy with backfill enabled", false, "true", 3, 0},
		{"v2 manifest switch", true, "false", 2, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pt := paramtable.Get()
			meta.WithSegmentIndexManifestWrites(t, tc.manifestWrites)
			SetMigrationTestParam(t, &pt.DataCoordCfg.ManifestIndexBackfillEnabled, tc.backfill)

			workerSlotKey := pt.DataNodeCfg.WorkerSlotUnit.Key
			buildParallelKey := pt.DataNodeCfg.BuildParallel.Key
			assert.NoError(t, pt.Save(workerSlotKey, "16"))
			assert.NoError(t, pt.Save(buildParallelKey, "1"))
			defer pt.Reset(workerSlotKey)
			defer pt.Reset(buildParallelKey)

			ctx := context.Background()
			scheduler := task.NewMockGlobalScheduler(t)
			alloc := allocator.NewMockAllocator(t)
			handler := meta.NewNMockHandler(t)
			storage := mocks.NewChunkManager(t)
			versionManager := NewIndexEngineVersionManager()
			catalog := mocks2.NewGenericCatalog(t)

			ms := metacache.NewMetaStore(nil)
			im := &IndexMeta{
				KeyLock:          lock.NewKeyLock[UniqueID](),
				Catalog:          catalog,
				SegmentBuildInfo: NewSegmentIndexBuildInfo(),
				Indexes:          make(map[UniqueID]map[UniqueID]*model.Index),
				SegmentIndexes:   typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
			}
			mt := &meta.Meta{
				Segments:     meta.NewSegmentsInfo(ms),
				MetaStore:    ms,
				IndexCatalog: im,
			}

			segment := &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
				ID:             1,
				StorageVersion: tc.storageVersion,
				CollectionID:   2,
				PartitionID:    3,
				State:          commonpb.SegmentState_Flushed,
				Binlogs: []*datapb.FieldBinlog{{
					FieldID: 101,
					Binlogs: []*datapb.Binlog{{MemorySize: 200 * 1024 * 1024}},
				}},
			}}
			mt.Segments.SetSegment(segment.GetID(), segment)
			im.Indexes[2] = map[UniqueID]*model.Index{
				5: {
					CollectionID: 2,
					FieldID:      101,
					IndexID:      5,
					IndexName:    meta.IndexName,
					IndexParams: []*commonpb.KeyValuePair{{
						Key: common.IndexTypeKey, Value: "FMINDEX",
					}},
				},
			}

			inspector := NewIndexInspector(ctx, nil, mt, im, scheduler, alloc, handler, storage, versionManager)
			alloc.EXPECT().AllocID(mock.Anything).Return(int64(12345), nil)
			catalog.EXPECT().Update(mock.Anything, mocks2.SaveOf(metastore.SegmentIndexType)).Run(mocks2.RunSaved(func(_ context.Context, index *model.SegmentIndex) {
				assert.Equal(t, tc.expected, int32(index.IndexStorePathVersion))
			})).Return(nil)
			queued := task.NewGlobalTaskScheduler(ctx, nil)
			t.Cleanup(queued.Stop)
			scheduler.EXPECT().Enqueue(mock.Anything).Run(func(scheduled task.Task) {
				assert.Equal(t, int64(4), scheduled.GetTaskSlot())
				queued.Enqueue(scheduled)
			}).Return()

			assert.NoError(t, inspector.createIndexForSegment(ctx, mt.GetCollection(segment.CollectionID), segment, 5))
			assert.Equal(t, 1, queued.GetPendingTaskCount(taskcommon.Index))
		})
	}
}

func TestIndexInspector_ReloadFromMetaNeverResolvesThroughHandler(t *testing.T) {
	// Recovery runs synchronously in Start(), so it must never load a
	// collection through the handler (rootcoord). It also never narrows the
	// estimate: a StorageV2 segment keeps its per-field binlog size, and a
	// manifest-backed V3 segment is recovered without FieldBinlog arrays (the
	// catalog does not persist them), so it keeps the Stats-derived whole
	// segment size.
	const (
		collID    = UniqueID(2)
		vecField  = UniqueID(101)
		numRows   = int64(3000)
		fieldSize = int64(600 * 1024 * 1024)
	)

	ctx := context.Background()
	notifyChan := make(chan int64, 1)
	scheduler := task.NewMockGlobalScheduler(t)
	alloc := allocator.NewMockAllocator(t)
	// no GetCollection expectation: any resolution attempt fails the test
	handler := meta.NewNMockHandler(t)
	storageCli := mocks.NewChunkManager(t)
	versionManager := NewIndexEngineVersionManager()
	catalog := mocks2.NewGenericCatalog(t)

	ms := metacache.NewMetaStore(nil)
	im := &IndexMeta{
		KeyLock:          lock.NewKeyLock[UniqueID](),
		Catalog:          catalog,
		SegmentBuildInfo: NewSegmentIndexBuildInfo(),
		Indexes:          make(map[UniqueID]map[UniqueID]*model.Index),
		SegmentIndexes:   typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
	}
	m := &meta.Meta{
		Segments:     meta.NewSegmentsInfo(ms),
		MetaStore:    ms,
		IndexCatalog: im,
	}
	im.Indexes[collID] = map[UniqueID]*model.Index{
		3: {
			CollectionID: collID,
			FieldID:      vecField,
			IndexID:      3,
			IndexName:    meta.IndexName,
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: "IVF_FLAT"},
			},
		},
	}
	catalog.EXPECT().Update(mock.Anything, mocks2.SaveOf(metastore.SegmentIndexType)).Return(nil)

	// segment 1 is StorageV2 as recovered from the catalog (per-field binlogs
	// persisted); segment 2 is a manifest-backed V3 segment as recovered from
	// the catalog: no FieldBinlog arrays, aggregate size on Stats only. Both
	// must keep the conservative size without any handler lookup.
	segments := []*meta.SegmentInfo{
		{
			SegmentInfo: &datapb.SegmentInfo{
				ID:             1,
				CollectionID:   collID,
				NumOfRows:      numRows,
				State:          commonpb.SegmentState_Flushed,
				StorageVersion: storage.StorageV2,
				Binlogs: []*datapb.FieldBinlog{
					{
						FieldID: vecField,
						Binlogs: []*datapb.Binlog{
							{EntriesNum: numRows, MemorySize: fieldSize},
						},
					},
				},
			},
		},
		{
			SegmentInfo: &datapb.SegmentInfo{
				ID:             2,
				CollectionID:   collID,
				NumOfRows:      numRows,
				State:          commonpb.SegmentState_Flushed,
				StorageVersion: storage.StorageV3,
				ManifestPath:   "manifest.json",
				Stats:          &datapb.Statistics{InsertBinlogSize: fieldSize},
			},
		},
	}
	for _, segment := range segments {
		m.Segments.SetSegment(segment.GetID(), segment)
		err := im.AddSegmentIndex(ctx, &model.SegmentIndex{
			CollectionID: collID,
			SegmentID:    segment.GetID(),
			IndexID:      3,
			BuildID:      100 + segment.GetID(),
			NumRows:      numRows,
			IndexState:   commonpb.IndexState_Unissued,
		})
		assert.NoError(t, err)
	}

	slots := make([]int64, 0, 2)
	scheduler.EXPECT().Enqueue(mock.Anything).Run(func(t task.Task) {
		slots = append(slots, t.GetTaskSlot())
	}).Return()

	inspector := NewIndexInspector(ctx, notifyChan, m, im, scheduler, alloc, handler, storageCli, versionManager)
	inspector.reloadFromMeta()

	assert.Len(t, slots, 2)
	indexParams := im.Indexes[collID][3].IndexParams
	for _, slot := range slots {
		assert.Equal(t, CalculateIndexTaskSlot(fieldSize, numRows, indexParams), slot)
	}
}

func TestIndexInspector_CreateIndexesForSegment_ExternalUnsorted(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().DataCoordCfg.EnableSortCompaction.Key, "true")
	paramtable.Get().Save(paramtable.Get().DataCoordCfg.EnableCompaction.Key, "true")
	defer func() {
		paramtable.Get().Reset(paramtable.Get().DataCoordCfg.EnableSortCompaction.Key)
		paramtable.Get().Reset(paramtable.Get().DataCoordCfg.EnableCompaction.Key)
	}()

	ctx := context.Background()
	notifyChan := make(chan int64, 1)
	scheduler := task.NewMockGlobalScheduler(t)
	alloc := allocator.NewMockAllocator(t)
	handler := meta.NewNMockHandler(t)
	storageCli := mocks.NewChunkManager(t)
	versionManager := NewIndexEngineVersionManager()
	catalog := mocks2.NewGenericCatalog(t)

	ms := metacache.NewMetaStore(nil)
	im := &IndexMeta{
		KeyLock:          lock.NewKeyLock[UniqueID](),
		Catalog:          catalog,
		SegmentBuildInfo: NewSegmentIndexBuildInfo(),
		Indexes:          make(map[UniqueID]map[UniqueID]*model.Index),
		SegmentIndexes:   typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
	}
	m := &meta.Meta{
		Segments:  meta.NewSegmentsInfo(ms),
		MetaStore: ms,
	}

	im.Indexes[2] = map[UniqueID]*model.Index{
		5: {
			CollectionID: 2,
			FieldID:      101,
			IndexID:      5,
			IndexName:    meta.IndexName,
		},
	}

	inspector := NewIndexInspector(ctx, notifyChan, m, im, scheduler, alloc, handler, storageCli, versionManager)
	handler.EXPECT().GetCollection(mock.Anything, mock.Anything).RunAndReturn(
		func(_ context.Context, collectionID int64) (*meta.CollectionInfo, error) {
			return m.GetCollection(collectionID), nil
		}).Maybe()

	t.Run("normal unsorted segment is skipped", func(t *testing.T) {
		m.AddCollection(&meta.CollectionInfo{
			ID: 2,
			Schema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{Name: "pk", FieldID: 100, DataType: schemapb.DataType_Int64},
				},
			},
		})

		segment := &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:           1,
				CollectionID: 2,
				State:        commonpb.SegmentState_Flushed,
				IsSorted:     false,
			},
		}
		m.Segments.SetSegment(segment.GetID(), segment)

		err := inspector.createIndexesForSegment(ctx, segment)
		assert.NoError(t, err)
		// No index should be created because segment is unsorted and collection is not external
		assert.True(t, im.IsUnIndexedSegment(2, 1))
	})

	t.Run("external unsorted segment is not skipped", func(t *testing.T) {
		m.AddCollection(&meta.CollectionInfo{
			ID: 2,
			Schema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{Name: "id", FieldID: 101, DataType: schemapb.DataType_Int64, ExternalField: "id"},
				},
			},
		})

		segment := &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:           1,
				CollectionID: 2,
				State:        commonpb.SegmentState_Flushed,
				IsSorted:     false,
				Binlogs: []*datapb.FieldBinlog{
					{FieldID: 101},
				},
			},
		}
		m.Segments.SetSegment(segment.GetID(), segment)

		handler.EXPECT().GetCollection(mock.Anything, int64(2)).Return(&meta.CollectionInfo{
			ID: 2,
			Schema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{{Name: "id", FieldID: 101, DataType: schemapb.DataType_Int64, ExternalField: "id"}},
			},
		}, nil).Maybe()
		alloc.EXPECT().AllocID(mock.Anything).Return(int64(12345), nil)
		catalog.EXPECT().Update(mock.Anything, mocks2.SaveOf(metastore.SegmentIndexType)).Return(nil)
		scheduler.EXPECT().Enqueue(mock.Anything).Return()

		err := inspector.createIndexesForSegment(ctx, segment)
		assert.NoError(t, err)
	})
}

func TestIndexInspector_CreateIndexForSegment_OverrideIndexType(t *testing.T) {
	ctx := context.Background()
	notifyChan := make(chan int64, 1)
	scheduler := task.NewMockGlobalScheduler(t)
	alloc := allocator.NewMockAllocator(t)
	handler := meta.NewNMockHandler(t)
	storage := mocks.NewChunkManager(t)
	versionManager := NewIndexEngineVersionManager()
	catalog := mocks2.NewGenericCatalog(t)

	ms := metacache.NewMetaStore(nil)
	im := &IndexMeta{
		KeyLock:          lock.NewKeyLock[UniqueID](),
		Catalog:          catalog,
		SegmentBuildInfo: NewSegmentIndexBuildInfo(),
		Indexes:          make(map[UniqueID]map[UniqueID]*model.Index),
		SegmentIndexes:   typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
	}
	mt := &meta.Meta{
		Segments:  meta.NewSegmentsInfo(ms),
		MetaStore: ms,
	}

	segment := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:           1,
			CollectionID: 2,
			PartitionID:  3,
			NumOfRows:    100,
			State:        commonpb.SegmentState_Flushed,
			IsSorted:     true,
			Level:        datapb.SegmentLevel_L1,
		},
	}
	mt.Segments.SetSegment(segment.GetID(), segment)

	im.Indexes[2] = map[UniqueID]*model.Index{
		5: {
			CollectionID: 2,
			FieldID:      101,
			IndexID:      5,
			IndexName:    meta.IndexName,
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: "IVF_FLAT"},
				{Key: paramtable.OverrideIndexTypeKey, Value: "DISKANN"},
			},
		},
	}

	inspector := NewIndexInspector(ctx, notifyChan, mt, im, scheduler, alloc, handler, storage, versionManager)

	alloc.EXPECT().AllocID(mock.Anything).Return(int64(12345), nil)
	catalog.EXPECT().Update(mock.Anything, mocks2.SaveOf(metastore.SegmentIndexType)).Return(nil)
	scheduler.EXPECT().Enqueue(mock.Anything).Return()

	err := inspector.createIndexForSegment(ctx, mt.GetCollection(segment.CollectionID), segment, 5)
	assert.NoError(t, err)

	segIndexes := im.GetSegmentIndexTasks(segment.CollectionID, segment.ID)
	segIdx, ok := segIndexes[5]
	assert.True(t, ok)
	assert.Equal(t, "DISKANN", segIdx.IndexType)
}

func TestIndexInspector_FunctionOutputSchemaVersionGate(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().DataCoordCfg.EnableSortCompaction.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().DataCoordCfg.EnableSortCompaction.Key)
	paramtable.Get().Save(paramtable.Get().DataCoordCfg.BumpSchemaVersionCompactionEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().DataCoordCfg.BumpSchemaVersionCompactionEnabled.Key)

	ctx := context.Background()
	notifyChan := make(chan int64, 1)
	scheduler := task.NewMockGlobalScheduler(t)
	alloc := allocator.NewMockAllocator(t)
	handler := meta.NewNMockHandler(t)
	storageCli := mocks.NewChunkManager(t)
	versionManager := NewIndexEngineVersionManager()
	catalog := mocks2.NewGenericCatalog(t)

	ms := metacache.NewMetaStore(nil)
	im := &IndexMeta{
		KeyLock:          lock.NewKeyLock[UniqueID](),
		Catalog:          catalog,
		SegmentBuildInfo: NewSegmentIndexBuildInfo(),
		Indexes:          make(map[UniqueID]map[UniqueID]*model.Index),
		SegmentIndexes:   typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
	}
	m := &meta.Meta{
		Segments:  meta.NewSegmentsInfo(ms),
		MetaStore: ms,
	}

	inspector := NewIndexInspector(ctx, notifyChan, m, im, scheduler, alloc, handler, storageCli, versionManager)
	collID := int64(10)
	collInfo := &meta.CollectionInfo{
		ID: collID,
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64},
				{FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar},
				{FieldID: 102, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector, IsFunctionOutput: true},
				{FieldID: 103, Name: "new_vector", DataType: schemapb.DataType_FloatVector, Nullable: true},
				{FieldID: 105, Name: "evo_tag", DataType: schemapb.DataType_VarChar, Nullable: true},
			},
			Functions: []*schemapb.FunctionSchema{
				{Name: "bm25_fn", Type: schemapb.FunctionType_BM25, OutputFieldIds: []int64{102}},
			},
		},
	}
	m.AddCollection(collInfo)
	handler.EXPECT().GetCollection(mock.Anything, collID).Return(collInfo, nil).Maybe()

	t.Run("build function output index when collection has no schema change", func(t *testing.T) {
		im.Indexes[collID] = map[UniqueID]*model.Index{
			5: {CollectionID: collID, FieldID: 102, IndexID: 5, IndexName: "bm25_idx"},
		}
		segment := &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:             1,
				CollectionID:   collID,
				State:          commonpb.SegmentState_Flushed,
				IsSorted:       true,
				StorageVersion: storage.StorageV3,
			},
		}
		m.Segments.SetSegment(segment.GetID(), segment)

		alloc.EXPECT().AllocID(mock.Anything).Return(int64(12346), nil).Once()
		catalog.EXPECT().Update(mock.Anything, mocks2.SaveOf(metastore.SegmentIndexType)).Return(nil).Once()
		scheduler.EXPECT().Enqueue(mock.Anything).Return().Once()

		err := inspector.createIndexesForSegment(ctx, segment)
		assert.NoError(t, err)
		assert.Contains(t, im.GetSegmentIndexTasks(collID, segment.GetID()), UniqueID(5))
	})

	t.Run("build non function output index", func(t *testing.T) {
		im.Indexes[collID] = map[UniqueID]*model.Index{
			7: {CollectionID: collID, FieldID: 103, IndexID: 7, IndexName: "new_vector_idx"},
		}
		segment := &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:             3,
				CollectionID:   collID,
				State:          commonpb.SegmentState_Flushed,
				IsSorted:       true,
				StorageVersion: storage.StorageV3,
			},
		}
		m.Segments.SetSegment(segment.GetID(), segment)

		alloc.EXPECT().AllocID(mock.Anything).Return(int64(12347), nil).Once()
		catalog.EXPECT().Update(mock.Anything, mocks2.SaveOf(metastore.SegmentIndexType)).Return(nil).Once()
		scheduler.EXPECT().Enqueue(mock.Anything).Return().Once()

		err := inspector.createIndexesForSegment(ctx, segment)
		assert.NoError(t, err)
		assert.Contains(t, im.GetSegmentIndexTasks(collID, segment.GetID()), UniqueID(7))
	})

	for _, tc := range []struct {
		name           string
		storageVersion int64
	}{
		{name: "StorageV2", storageVersion: storage.StorageV2},
		{name: "recovered StorageV3", storageVersion: storage.StorageV3},
	} {
		t.Run("build non function output indexes when schema behind/"+tc.name, func(t *testing.T) {
			collInfo.Schema.Version = 2
			defer func() { collInfo.Schema.Version = 0 }()
			im.Indexes[collID] = map[UniqueID]*model.Index{
				8:  {CollectionID: collID, FieldID: 101, IndexID: 8, IndexName: "text_idx"},
				9:  {CollectionID: collID, FieldID: 102, IndexID: 9, IndexName: "bm25_idx"},
				15: {CollectionID: collID, FieldID: 105, IndexID: 15, IndexName: "evo_tag_idx"},
				16: {CollectionID: collID, FieldID: 103, IndexID: 16, IndexName: "new_vector_idx"},
			}
			segment := &meta.SegmentInfo{
				SegmentInfo: &datapb.SegmentInfo{
					ID:             20 + tc.storageVersion,
					CollectionID:   collID,
					NumOfRows:      6000,
					State:          commonpb.SegmentState_Flushed,
					IsSorted:       true,
					StorageVersion: tc.storageVersion,
					SchemaVersion:  0,
				},
			}
			if tc.storageVersion == storage.StorageV2 {
				segment.Binlogs = []*datapb.FieldBinlog{
					{FieldID: 0, ChildFields: []int64{100, 101}, Binlogs: []*datapb.Binlog{{LogID: 1000, EntriesNum: 6000}}},
				}
			} else {
				// Recovered V3 segments keep their data in the manifest, not Binlogs.
				// This fixture verifies scheduling only; it does not read a V3 manifest.
				segment.ManifestPath = "manifest"
			}
			m.Segments.SetSegment(segment.GetID(), segment)

			buildID := 12360 + tc.storageVersion*10
			alloc.EXPECT().AllocID(mock.Anything).RunAndReturn(func(context.Context) (int64, error) {
				buildID++
				return buildID, nil
			}).Times(3)
			catalog.EXPECT().Update(mock.Anything, mocks2.SaveOf(metastore.SegmentIndexType)).Return(nil).Times(3)
			scheduler.EXPECT().Enqueue(mock.Anything).Return().Times(3)

			err := inspector.createIndexesForSegment(ctx, segment)
			assert.NoError(t, err)
			segIndexes := im.GetSegmentIndexTasks(collID, segment.GetID())
			assert.Contains(t, segIndexes, UniqueID(8))
			assert.Contains(t, segIndexes, UniqueID(15))
			assert.Contains(t, segIndexes, UniqueID(16))
			assert.NotContains(t, segIndexes, UniqueID(9))
		})
	}

	for offset, tc := range []struct {
		name           string
		storageVersion int64
		binlogs        []*datapb.FieldBinlog
		wantBuild      bool
	}{
		{
			name:           "StorageV2 materialized BM25 output in column group",
			storageVersion: storage.StorageV2,
			binlogs: []*datapb.FieldBinlog{
				{FieldID: 0, ChildFields: []int64{100, 101, 102}, Binlogs: []*datapb.Binlog{{LogID: 1000, EntriesNum: 6000}}},
			},
			wantBuild: true,
		},
		{
			name:           "StorageV2 materialized BM25 output as field binlog",
			storageVersion: storage.StorageV2,
			binlogs: []*datapb.FieldBinlog{
				{FieldID: 102, Binlogs: []*datapb.Binlog{{LogID: 1000, EntriesNum: 6000}}},
			},
			wantBuild: true,
		},
		{
			name:           "StorageV2 BM25 column group without files",
			storageVersion: storage.StorageV2,
			binlogs: []*datapb.FieldBinlog{
				{FieldID: 0, ChildFields: []int64{100, 101, 102}},
			},
		},
		{
			name:           "StorageV3 binlogs do not establish BM25 output",
			storageVersion: storage.StorageV3,
			binlogs: []*datapb.FieldBinlog{
				{FieldID: 0, ChildFields: []int64{100, 101, 102}, Binlogs: []*datapb.Binlog{{LogID: 1000, EntriesNum: 6000}}},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			collInfo.Schema.Version = 2
			defer func() { collInfo.Schema.Version = 0 }()
			im.Indexes[collID] = map[UniqueID]*model.Index{
				17: {CollectionID: collID, FieldID: 102, IndexID: 17, IndexName: "bm25_idx"},
			}
			segment := &meta.SegmentInfo{
				SegmentInfo: &datapb.SegmentInfo{
					ID:             40 + int64(offset),
					CollectionID:   collID,
					NumOfRows:      6000,
					State:          commonpb.SegmentState_Flushed,
					IsSorted:       true,
					StorageVersion: tc.storageVersion,
					SchemaVersion:  0,
					Binlogs:        tc.binlogs,
				},
			}
			m.Segments.SetSegment(segment.GetID(), segment)

			if tc.wantBuild {
				alloc.EXPECT().AllocID(mock.Anything).Return(12400+int64(offset), nil).Once()
				catalog.EXPECT().CreateSegmentIndex(mock.Anything, mock.Anything).Return(nil).Once()
				scheduler.EXPECT().Enqueue(mock.Anything).Return().Once()
			}

			require.NoError(t, inspector.createIndexesForSegment(ctx, segment))
			segIndexes := im.GetSegmentIndexTasks(collID, segment.GetID())
			if tc.wantBuild {
				assert.Contains(t, segIndexes, UniqueID(17))
			} else {
				assert.NotContains(t, segIndexes, UniqueID(17))
			}
		})
	}

	t.Run("defer index build when schema is unresolvable", func(t *testing.T) {
		unresolvableCollID := int64(11)
		handler.EXPECT().GetCollection(mock.Anything, unresolvableCollID).
			Return(nil, errors.New("mock rootcoord unreachable")).Once()
		im.Indexes[unresolvableCollID] = map[UniqueID]*model.Index{
			10: {CollectionID: unresolvableCollID, FieldID: 102, IndexID: 10, IndexName: "unresolvable_schema_idx"},
		}
		segment := &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:           5,
				CollectionID: unresolvableCollID,
				State:        commonpb.SegmentState_Flushed,
				IsSorted:     true,
				Binlogs: []*datapb.FieldBinlog{
					{FieldID: 0, ChildFields: []int64{100, 101}},
				},
			},
		}
		m.Segments.SetSegment(segment.GetID(), segment)

		err := inspector.createIndexesForSegment(ctx, segment)
		assert.NoError(t, err)
		assert.NotContains(t, im.GetSegmentIndexTasks(unresolvableCollID, segment.GetID()), UniqueID(10))
	})

	t.Run("defer index build when indexed field is unknown to schema", func(t *testing.T) {
		im.Indexes[collID] = map[UniqueID]*model.Index{
			11: {CollectionID: collID, FieldID: 104, IndexID: 11, IndexName: "stale_schema_idx"},
		}
		segment := &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:           6,
				CollectionID: collID,
				State:        commonpb.SegmentState_Flushed,
				IsSorted:     true,
				Binlogs: []*datapb.FieldBinlog{
					{FieldID: 0, ChildFields: []int64{100, 101}},
				},
			},
		}
		m.Segments.SetSegment(segment.GetID(), segment)

		err := inspector.createIndexesForSegment(ctx, segment)
		assert.NoError(t, err)
		assert.NotContains(t, im.GetSegmentIndexTasks(collID, segment.GetID()), UniqueID(11))
	})

	t.Run("create V3 function output index when segment schema is caught up", func(t *testing.T) {
		collInfo.Schema.Version = 5
		defer func() { collInfo.Schema.Version = 0 }()
		im.Indexes[collID] = map[UniqueID]*model.Index{
			12: {CollectionID: collID, FieldID: 102, IndexID: 12, IndexName: "bm25_idx_v3_caughtup"},
		}
		segment := &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:             7,
				CollectionID:   collID,
				State:          commonpb.SegmentState_Flushed,
				IsSorted:       true,
				StorageVersion: storage.StorageV3,
				SchemaVersion:  5,
				Binlogs: []*datapb.FieldBinlog{
					{FieldID: 0, ChildFields: []int64{100, 101}},
				},
			},
		}
		m.Segments.SetSegment(segment.GetID(), segment)

		alloc.EXPECT().AllocID(mock.Anything).Return(int64(12349), nil).Once()
		catalog.EXPECT().Update(mock.Anything, mocks2.SaveOf(metastore.SegmentIndexType)).Return(nil).Once()
		scheduler.EXPECT().Enqueue(mock.Anything).Return().Once()

		err := inspector.createIndexesForSegment(ctx, segment)
		assert.NoError(t, err)
		assert.Contains(t, im.GetSegmentIndexTasks(collID, segment.GetID()), UniqueID(12))
	})

	t.Run("skip V3 function output index when segment schema is behind", func(t *testing.T) {
		collInfo.Schema.Version = 5
		defer func() { collInfo.Schema.Version = 0 }()
		im.Indexes[collID] = map[UniqueID]*model.Index{
			13: {CollectionID: collID, FieldID: 102, IndexID: 13, IndexName: "bm25_idx_v3_behind"},
		}
		segment := &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:             8,
				CollectionID:   collID,
				State:          commonpb.SegmentState_Flushed,
				IsSorted:       true,
				StorageVersion: storage.StorageV3,
				SchemaVersion:  3,
				Binlogs: []*datapb.FieldBinlog{
					{FieldID: 0, ChildFields: []int64{100, 101}},
				},
			},
		}
		m.Segments.SetSegment(segment.GetID(), segment)

		err := inspector.createIndexesForSegment(ctx, segment)
		assert.NoError(t, err)
		assert.NotContains(t, im.GetSegmentIndexTasks(collID, segment.GetID()), UniqueID(13))
	})

	t.Run("create V3 function output index when segment schema is ahead", func(t *testing.T) {
		collInfo.Schema.Version = 5
		defer func() { collInfo.Schema.Version = 0 }()
		im.Indexes[collID] = map[UniqueID]*model.Index{
			14: {CollectionID: collID, FieldID: 102, IndexID: 14, IndexName: "bm25_idx_v3_ahead"},
		}
		segment := &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:             9,
				CollectionID:   collID,
				State:          commonpb.SegmentState_Flushed,
				IsSorted:       true,
				StorageVersion: storage.StorageV3,
				SchemaVersion:  6,
				Binlogs: []*datapb.FieldBinlog{
					{FieldID: 0, ChildFields: []int64{100, 101}},
				},
			},
		}
		m.Segments.SetSegment(segment.GetID(), segment)

		alloc.EXPECT().AllocID(mock.Anything).Return(int64(12350), nil).Once()
		catalog.EXPECT().Update(mock.Anything, mocks2.SaveOf(metastore.SegmentIndexType)).Return(nil).Once()
		scheduler.EXPECT().Enqueue(mock.Anything).Return().Once()

		err := inspector.createIndexesForSegment(ctx, segment)
		assert.NoError(t, err)
		assert.Contains(t, im.GetSegmentIndexTasks(collID, segment.GetID()), UniqueID(14))
	})
}

func TestIndexInspector_estimateIndexFieldSize(t *testing.T) {
	const (
		collID   = UniqueID(2)
		vecField = UniqueID(101)
		numRows  = int64(3000)
		// The synthetic column group of an external segment covers every
		// column at once, so it is much larger than the indexed field alone.
		groupSize = int64(2 * 1024 * 1024 * 1024)
	)

	ctx := context.Background()
	notifyChan := make(chan int64, 1)
	scheduler := task.NewMockGlobalScheduler(t)
	alloc := allocator.NewMockAllocator(t)
	handler := meta.NewNMockHandler(t)
	storageCli := mocks.NewChunkManager(t)
	versionManager := NewIndexEngineVersionManager()

	ms := metacache.NewMetaStore(nil)
	im := &IndexMeta{
		KeyLock:          lock.NewKeyLock[UniqueID](),
		SegmentBuildInfo: NewSegmentIndexBuildInfo(),
		Indexes:          make(map[UniqueID]map[UniqueID]*model.Index),
		SegmentIndexes:   typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
	}
	m := &meta.Meta{
		Segments:     meta.NewSegmentsInfo(ms),
		MetaStore:    ms,
		IndexCatalog: im,
	}
	inspector := NewIndexInspector(ctx, notifyChan, m, im, scheduler, alloc, handler, storageCli, versionManager)
	handler.EXPECT().GetCollection(mock.Anything, mock.Anything).RunAndReturn(
		func(_ context.Context, collectionID int64) (*meta.CollectionInfo, error) {
			return m.GetCollection(collectionID), nil
		}).Maybe()

	// Nullable is set on every user field: create time forces it for non
	// milvus-table external collections (Pass 2 of
	// NormalizeAndValidateExternalCollectionSchema), so this is the only
	// schema shape production can produce here.
	externalSchema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, Nullable: true, ExternalField: "pk_col"},
			{
				FieldID:       vecField,
				Name:          "vec",
				DataType:      schemapb.DataType_FloatVector,
				Nullable:      true,
				ExternalField: "vec_col",
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.DimKey, Value: "128"},
				},
			},
		},
	}
	// An external segment carries a single fake column group listing every
	// field in ChildFields, so getFieldBinlogSize reports the whole segment.
	externalSegment := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             1,
			CollectionID:   collID,
			NumOfRows:      numRows,
			StorageVersion: storage.StorageV3,
			ManifestPath:   "manifest.json",
			Binlogs: []*datapb.FieldBinlog{
				{
					FieldID:     0,
					ChildFields: []int64{100, vecField},
					Binlogs: []*datapb.Binlog{
						{EntriesNum: numRows, MemorySize: groupSize},
					},
				},
			},
		},
	}

	t.Run("collection not found falls back to binlog size", func(t *testing.T) {
		assert.Equal(t, groupSize, inspector.estimateIndexFieldSize(ctx, m.GetCollection(collID), externalSegment, vecField))
	})

	t.Run("shared column group is attributed per field", func(t *testing.T) {
		// a normal storage v3 segment sharing one column group behaves the
		// same way: only the indexed column is read out of the group
		m.AddCollection(&meta.CollectionInfo{
			ID: collID,
			Schema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64},
					{
						FieldID:  vecField,
						Name:     "vec",
						DataType: schemapb.DataType_FloatVector,
						TypeParams: []*commonpb.KeyValuePair{
							{Key: common.DimKey, Value: "128"},
						},
					},
				},
			},
		})
		assert.Equal(t, int64(128*4)*numRows, inspector.estimateIndexFieldSize(ctx, m.GetCollection(collID), externalSegment, vecField))
	})

	t.Run("single field column group keeps the measured size", func(t *testing.T) {
		m.AddCollection(&meta.CollectionInfo{ID: collID, Schema: externalSchema})
		segment := &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:             2,
				CollectionID:   collID,
				NumOfRows:      numRows,
				StorageVersion: storage.StorageV3,
				ManifestPath:   "manifest.json",
				Binlogs: []*datapb.FieldBinlog{
					{
						FieldID: vecField,
						Binlogs: []*datapb.Binlog{
							{EntriesNum: numRows, MemorySize: groupSize},
						},
					},
				},
			},
		}
		assert.Equal(t, groupSize, inspector.estimateIndexFieldSize(ctx, m.GetCollection(collID), segment, vecField))
	})

	t.Run("storage v2 shared group falls back to the group size", func(t *testing.T) {
		m.AddCollection(&meta.CollectionInfo{ID: collID, Schema: externalSchema})
		segment := &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:             3,
				CollectionID:   collID,
				NumOfRows:      numRows,
				StorageVersion: storage.StorageV2,
				Binlogs: []*datapb.FieldBinlog{
					{
						FieldID:     0,
						ChildFields: []int64{100, vecField},
						Binlogs: []*datapb.Binlog{
							{EntriesNum: numRows, MemorySize: groupSize},
						},
					},
				},
			},
		}
		assert.Equal(t, groupSize, inspector.estimateIndexFieldSize(ctx, m.GetCollection(collID), segment, vecField))
	})

	t.Run("external collection estimates from schema", func(t *testing.T) {
		// all user fields are nullable, so the vector is charged its width
		// plus the nullable encoding overhead instead of the whole group
		m.AddCollection(&meta.CollectionInfo{ID: collID, Schema: externalSchema})
		assert.Equal(t, int64(128*4+meta.NullableFixedWidthPadPerRow)*numRows, inspector.estimateIndexFieldSize(ctx, m.GetCollection(collID), externalSegment, vecField))
	})

	t.Run("external collection falls back on unknown field", func(t *testing.T) {
		m.AddCollection(&meta.CollectionInfo{ID: collID, Schema: externalSchema})
		assert.Equal(t, groupSize, inspector.estimateIndexFieldSize(ctx, m.GetCollection(collID), externalSegment, 999))
	})
}

func TestIndexInspector_CreateIndexForSegment_ExternalTaskSlot(t *testing.T) {
	paramtable.Init()

	const (
		collID   = UniqueID(2)
		vecField = UniqueID(101)
		indexID  = UniqueID(5)
		numRows  = int64(3000)
		// 2GB column group: the whole-segment size would ask for
		// (2GB / 512MB) * indexTaskSlotUsage slots.
		groupSize = int64(2 * 1024 * 1024 * 1024)
	)

	ctx := context.Background()
	notifyChan := make(chan int64, 1)
	scheduler := task.NewMockGlobalScheduler(t)
	alloc := allocator.NewMockAllocator(t)
	handler := meta.NewNMockHandler(t)
	storageCli := mocks.NewChunkManager(t)
	versionManager := NewIndexEngineVersionManager()
	catalog := mocks2.NewGenericCatalog(t)

	ms := metacache.NewMetaStore(nil)
	im := &IndexMeta{
		KeyLock:          lock.NewKeyLock[UniqueID](),
		Catalog:          catalog,
		SegmentBuildInfo: NewSegmentIndexBuildInfo(),
		Indexes:          make(map[UniqueID]map[UniqueID]*model.Index),
		SegmentIndexes:   typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
	}
	m := &meta.Meta{
		Segments:     meta.NewSegmentsInfo(ms),
		MetaStore:    ms,
		IndexCatalog: im,
	}
	im.Indexes[collID] = map[UniqueID]*model.Index{
		indexID: {
			CollectionID: collID,
			FieldID:      vecField,
			IndexID:      indexID,
			IndexName:    meta.IndexName,
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: "IVF_FLAT"},
			},
		},
	}
	// production shape: non milvus-table external user fields are always
	// nullable (Pass 2 of NormalizeAndValidateExternalCollectionSchema)
	m.AddCollection(&meta.CollectionInfo{
		ID: collID,
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, Nullable: true, ExternalField: "pk_col"},
				{
					FieldID:       vecField,
					Name:          "vec",
					DataType:      schemapb.DataType_FloatVector,
					Nullable:      true,
					ExternalField: "vec_col",
					TypeParams: []*commonpb.KeyValuePair{
						{Key: common.DimKey, Value: "128"},
					},
				},
			},
		},
	})

	segment := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             1,
			CollectionID:   collID,
			PartitionID:    3,
			NumOfRows:      numRows,
			State:          commonpb.SegmentState_Flushed,
			Level:          datapb.SegmentLevel_L1,
			StorageVersion: storage.StorageV3,
			ManifestPath:   "manifest.json",
			Binlogs: []*datapb.FieldBinlog{
				{
					FieldID:     0,
					ChildFields: []int64{100, vecField},
					Binlogs: []*datapb.Binlog{
						{EntriesNum: numRows, MemorySize: groupSize},
					},
				},
			},
		},
	}
	m.Segments.SetSegment(segment.GetID(), segment)

	inspector := NewIndexInspector(ctx, notifyChan, m, im, scheduler, alloc, handler, storageCli, versionManager)

	var enqueuedSlot int64
	alloc.EXPECT().AllocID(mock.Anything).Return(int64(12345), nil)
	catalog.EXPECT().Update(mock.Anything, mocks2.SaveOf(metastore.SegmentIndexType)).Return(nil)
	scheduler.EXPECT().Enqueue(mock.Anything).Run(func(t task.Task) {
		enqueuedSlot = t.GetTaskSlot()
	}).Return()

	err := inspector.createIndexForSegment(ctx, m.GetCollection(collID), segment, indexID)
	assert.NoError(t, err)

	// A 128 dim nullable float vector over 3000 rows is bounded by its width
	// plus the nullable encoding overhead — ~1.5MB, the smallest slot bucket,
	// instead of the whole 2GB column group.
	indexParams := im.Indexes[collID][indexID].IndexParams
	expected := CalculateIndexTaskSlot(int64(128*4+meta.NullableFixedWidthPadPerRow)*numRows, numRows, indexParams)
	assert.Equal(t, expected, enqueuedSlot)
	assert.Less(t, enqueuedSlot, CalculateIndexTaskSlot(groupSize, numRows, indexParams))
}

func TestIndexInspectorPKLookupWithoutUserIndex(t *testing.T) {
	ctx := context.Background()
	const collID, segID, fieldID, buildID = int64(11), int64(31), int64(101), int64(51)
	scheduler := task.NewMockGlobalScheduler(t)
	alloc := allocator.NewMockAllocator(t)
	handler := meta.NewNMockHandler(t)
	storageCli := mocks.NewChunkManager(t)
	versions := NewIndexEngineVersionManager()
	catalog := mocks2.NewGenericCatalog(t)
	store := metacache.NewMetaStore(nil)
	im := &IndexMeta{
		KeyLock: lock.NewKeyLock[UniqueID](), Catalog: catalog, SegmentBuildInfo: NewSegmentIndexBuildInfo(),
		Indexes:        make(map[int64]map[int64]*model.Index),
		SegmentIndexes: typeutil.NewConcurrentMap[int64, *typeutil.ConcurrentMap[int64, *model.SegmentIndex]](),
	}
	mt := &meta.Meta{Ctx: ctx, Segments: meta.NewSegmentsInfo(store), MetaStore: store, IndexCatalog: im}
	collection := &meta.CollectionInfo{ID: collID, Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: fieldID, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_VarChar},
	}}}
	mt.AddCollection(collection)
	im.SetCollectionSchemaGetter(func(id int64) *schemapb.CollectionSchema { return mt.GetCollection(id).Schema })
	mt.Segments.SetSegment(segID, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
		ID: segID, CollectionID: collID, PartitionID: 21, NumOfRows: 1, State: commonpb.SegmentState_Flushed,
		Level: datapb.SegmentLevel_L1, StorageVersion: storage.StorageV3, ManifestPath: "files/manifest/1/1",
	}})
	inspector := NewIndexInspector(ctx, make(chan int64, 1), mt, im, scheduler, alloc, handler, storageCli, versions)
	assert.Equal(t, []int64{segID}, inspector.getUnIndexTaskSegments(ctx))
	handler.EXPECT().GetCollection(mock.Anything, collID).Return(collection, nil).Once()
	alloc.EXPECT().AllocID(mock.Anything).Return(buildID, nil).Once()
	catalog.EXPECT().Update(mock.Anything, mocks2.SaveOf(metastore.SegmentIndexType)).Return(nil).Once()
	scheduler.EXPECT().Enqueue(mock.Anything).Return().Once()
	inspector.notifyIndexSegments(segID)
	inspector.processIndexSegments(ctx, false)
	assert.Empty(t, inspector.getUnIndexTaskSegments(ctx))
	assert.Empty(t, inspector.popIndexSegments(true))
	assert.Empty(t, im.GetIndexesForCollection(collID, ""))
	job := im.GetSegmentIndexTasks(collID, segID)[-fieldID]
	if !assert.NotNil(t, job) {
		return
	}
	assert.Equal(t, common.PKIndexTypeSTLSort, job.IndexType)
	assert.Equal(t, indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED, job.IndexStorePathVersion)
	build := NewIndexBuildTask(job, 1, mt, im, handler, storageCli, versions)
	assert.False(t, build.CanCompleteOnCoordinator())
	handler.EXPECT().GetCollection(mock.Anything, collID).Return(collection, nil).Maybe()
	assert.NotNil(t, build.prepareForWorker(ctx))
	_, err := im.buildFinishedSegmentIndex(job, &workerpb.IndexTaskInfo{State: commonpb.IndexState_Finished})
	assert.Error(t, err)
	assert.False(t, im.GetPKLookupIndexReady(collID, segID, fieldID))
}

func TestIndexInspectorUnsortedWithoutLookup(t *testing.T) {
	store := metacache.NewMetaStore(nil)
	mt := &meta.Meta{MetaStore: store}
	im := NewSegmentIndexMeta(nil)
	im.Indexes[1] = map[int64]*model.Index{5: {CollectionID: 1, FieldID: 100, IndexID: 5}}
	inspector := &IndexInspector{meta: mt, indexMeta: im}
	segments := []*meta.SegmentInfo{meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 3, CollectionID: 1, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, NumOfRows: 10,
	})}
	assert.Empty(t, inspector.missingIndexTasks(1, segments))
	for _, external := range []string{"", "id"} {
		mt.AddCollection(&meta.CollectionInfo{ID: 1, Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, ExternalField: external},
		}}})
		assert.Equal(t, external != "", inspector.missingIndexTasks(1, segments).Contain(3))
	}
}
