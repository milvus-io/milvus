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

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/task"
	mocks2 "github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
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
		catalog := mocks2.NewDataCoordCatalog(t)

		im := &IndexMeta{
			KeyLock:          lock.NewKeyLock[UniqueID](),
			Catalog:          catalog,
			SegmentBuildInfo: NewSegmentIndexBuildInfo(),
			Indexes:          make(map[UniqueID]map[UniqueID]*model.Index),
			SegmentIndexes:   typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
		}

		mt := &meta.Meta{
			Segments:    meta.NewSegmentsInfo(),
			Collections: typeutil.NewConcurrentMap[UniqueID, *meta.CollectionInfo](),

			IndexCatalog: im,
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
		catalog.EXPECT().CreateSegmentIndex(mock.Anything, mock.Anything).Return(nil)
		catalog.EXPECT().AlterSegmentIndexes(mock.Anything, mock.Anything).Return(nil)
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
	heavyKey := pt.DataCoordCfg.IndexTaskSlotUsage.Key
	scalarKey := pt.DataCoordCfg.ScalarIndexTaskSlotUsage.Key
	assert.NoError(t, pt.Save(heavyKey, "64"))
	assert.NoError(t, pt.Save(scalarKey, "16"))
	defer pt.Reset(heavyKey)
	defer pt.Reset(scalarKey)

	ctx := context.Background()
	notifyChan := make(chan int64, 1)
	scheduler := task.NewMockGlobalScheduler(t)
	alloc := allocator.NewMockAllocator(t)
	handler := meta.NewNMockHandler(t)
	storage := mocks.NewChunkManager(t)
	versionManager := NewIndexEngineVersionManager()
	catalog := mocks2.NewDataCoordCatalog(t)

	im := &IndexMeta{
		KeyLock:          lock.NewKeyLock[UniqueID](),
		Catalog:          catalog,
		SegmentBuildInfo: NewSegmentIndexBuildInfo(),
		Indexes:          make(map[UniqueID]map[UniqueID]*model.Index),
		SegmentIndexes:   typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
	}

	mt := &meta.Meta{
		Segments:    meta.NewSegmentsInfo(),
		Collections: typeutil.NewConcurrentMap[UniqueID, *meta.CollectionInfo](),

		IndexCatalog: im,
	}

	inspector := NewIndexInspector(ctx, notifyChan, mt, im, scheduler, alloc, handler, storage, versionManager)

	catalog.EXPECT().CreateSegmentIndex(mock.Anything, mock.Anything).Return(nil)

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

func TestIndexInspector_CreateIndexForSegment_FMIndexUsesMemoryBasedSlots(t *testing.T) {
	pt := paramtable.Get()
	heavyKey := pt.DataCoordCfg.IndexTaskSlotUsage.Key
	scalarKey := pt.DataCoordCfg.ScalarIndexTaskSlotUsage.Key
	assert.NoError(t, pt.Save(heavyKey, "64"))
	assert.NoError(t, pt.Save(scalarKey, "16"))
	defer pt.Reset(heavyKey)
	defer pt.Reset(scalarKey)

	ctx := context.Background()
	scheduler := task.NewMockGlobalScheduler(t)
	alloc := allocator.NewMockAllocator(t)
	handler := meta.NewNMockHandler(t)
	storageCli := mocks.NewChunkManager(t)
	versionManager := NewIndexEngineVersionManager()
	catalog := mocks2.NewDataCoordCatalog(t)

	mt, im := newSlotTestMeta(catalog)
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

	segment := &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
		ID:           1,
		CollectionID: 2,
		PartitionID:  3,
		State:        commonpb.SegmentState_Flushed,
		Binlogs: []*datapb.FieldBinlog{{
			FieldID: 101,
			Binlogs: []*datapb.Binlog{{MemorySize: 200 * 1024 * 1024}},
		}},
	}}
	mt.Segments.SetSegment(segment.GetID(), segment)

	inspector := NewIndexInspector(ctx, nil, mt, im, scheduler, alloc, handler, storageCli, versionManager)
	alloc.EXPECT().AllocID(mock.Anything).Return(int64(12345), nil)
	catalog.EXPECT().CreateSegmentIndex(mock.Anything, mock.Anything).Return(nil)
	scheduler.EXPECT().Enqueue(mock.Anything).Run(func(scheduled task.Task) {
		assert.Equal(t, int64(4), scheduled.GetTaskSlot())
	}).Return()

	assert.NoError(t, inspector.createIndexForSegment(ctx, nil, segment, 5))
}

func TestIndexInspector_isExternalCollection(t *testing.T) {
	ctx := context.Background()
	notifyChan := make(chan int64, 1)
	scheduler := task.NewMockGlobalScheduler(t)
	alloc := allocator.NewMockAllocator(t)
	handler := meta.NewNMockHandler(t)
	storageCli := mocks.NewChunkManager(t)
	versionManager := NewIndexEngineVersionManager()

	im := &IndexMeta{
		KeyLock:          lock.NewKeyLock[UniqueID](),
		SegmentBuildInfo: NewSegmentIndexBuildInfo(),
		Indexes:          make(map[UniqueID]map[UniqueID]*model.Index),
		SegmentIndexes:   typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
	}

	m := &meta.Meta{
		Segments:    meta.NewSegmentsInfo(),
		Collections: typeutil.NewConcurrentMap[UniqueID, *meta.CollectionInfo](),

		IndexCatalog: im,
	}

	inspector := NewIndexInspector(ctx, notifyChan, m, im, scheduler, alloc, handler, storageCli, versionManager)

	t.Run("collection not found", func(t *testing.T) {
		assert.False(t, inspector.isExternalCollection(999))
	})

	t.Run("normal collection is not external", func(t *testing.T) {
		m.Collections.Insert(10, &meta.CollectionInfo{
			ID: 10,
			Schema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{Name: "pk", FieldID: 100, DataType: schemapb.DataType_Int64},
				},
			},
		})
		assert.False(t, inspector.isExternalCollection(10))
	})

	t.Run("external collection is external", func(t *testing.T) {
		m.Collections.Insert(20, &meta.CollectionInfo{
			ID: 20,
			Schema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{Name: "id", FieldID: 101, DataType: schemapb.DataType_Int64, ExternalField: "id"},
				},
			},
		})
		assert.True(t, inspector.isExternalCollection(20))
	})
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
	catalog := mocks2.NewDataCoordCatalog(t)

	im := &IndexMeta{
		KeyLock:          lock.NewKeyLock[UniqueID](),
		Catalog:          catalog,
		SegmentBuildInfo: NewSegmentIndexBuildInfo(),
		Indexes:          make(map[UniqueID]map[UniqueID]*model.Index),
		SegmentIndexes:   typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
	}

	m := &meta.Meta{
		Segments:    meta.NewSegmentsInfo(),
		Collections: typeutil.NewConcurrentMap[UniqueID, *meta.CollectionInfo](),

		IndexCatalog: im,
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

	t.Run("normal unsorted segment is skipped", func(t *testing.T) {
		m.Collections.Insert(2, &meta.CollectionInfo{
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
		m.Collections.Insert(2, &meta.CollectionInfo{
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
		catalog.EXPECT().CreateSegmentIndex(mock.Anything, mock.Anything).Return(nil)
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
	catalog := mocks2.NewDataCoordCatalog(t)

	im := &IndexMeta{
		KeyLock:          lock.NewKeyLock[UniqueID](),
		Catalog:          catalog,
		SegmentBuildInfo: NewSegmentIndexBuildInfo(),
		Indexes:          make(map[UniqueID]map[UniqueID]*model.Index),
		SegmentIndexes:   typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
	}

	mt := &meta.Meta{
		Segments:    meta.NewSegmentsInfo(),
		Collections: typeutil.NewConcurrentMap[UniqueID, *meta.CollectionInfo](),

		IndexCatalog: im,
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
	catalog.EXPECT().CreateSegmentIndex(mock.Anything, mock.Anything).Return(nil)
	scheduler.EXPECT().Enqueue(mock.Anything).Return()

	err := inspector.createIndexForSegment(ctx, nil, segment, 5)
	assert.NoError(t, err)

	segIndexes := im.GetSegmentIndexes(segment.CollectionID, segment.ID)
	segIdx, ok := segIndexes[5]
	assert.True(t, ok)
	assert.Equal(t, "DISKANN", segIdx.IndexType)
}

type noRawDataInspectorAllocator struct{ allocator.Allocator }

type noRawDataInspectorScheduler struct{ task.GlobalScheduler }

func TestNoRawDataInspectorPersistsLocalOverride(t *testing.T) {
	paramtable.Init()
	previous := Params.KnowhereConfig.Enable.SwapTempValue("true")
	defer Params.KnowhereConfig.Enable.SwapTempValue(previous)
	const overrideKey = "knowhere.HNSW.build.override_index_type"
	require.NoError(t, Params.Save(overrideKey, "FLAT"))
	defer Params.Reset(overrideKey)

	it, collection := newNoRawDataIndexTask(t, 1, true)
	const buildID int64 = 10
	alloc := mockey.Mock((*noRawDataInspectorAllocator).AllocID).Return(buildID, nil).Build()
	defer alloc.UnPatch()
	queued := mockey.Mock((*noRawDataInspectorScheduler).Enqueue).Return().Build()
	defer queued.UnPatch()
	inspector := &IndexInspector{
		indexMeta: it.indexMeta, meta: it.meta, allocator: &noRawDataInspectorAllocator{},
		scheduler: &noRawDataInspectorScheduler{}, indexEngineVersionManager: it.indexEngineVersionManager,
	}
	segment := it.meta.GetSegment(t.Context(), it.SegmentID)
	require.NoError(t, inspector.createIndexForSegment(t.Context(), collection, segment, it.IndexID))
	record, ok := it.indexMeta.GetIndexJob(buildID)
	require.True(t, ok)
	require.Equal(t, commonpb.IndexState_Unissued, record.IndexState)
	require.Equal(t, "FLAT", record.IndexType)
	require.Equal(t, 1, queued.Times())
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
	catalog := mocks2.NewDataCoordCatalog(t)

	im := &IndexMeta{
		KeyLock:          lock.NewKeyLock[UniqueID](),
		Catalog:          catalog,
		SegmentBuildInfo: NewSegmentIndexBuildInfo(),
		Indexes:          make(map[UniqueID]map[UniqueID]*model.Index),
		SegmentIndexes:   typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
	}

	m := &meta.Meta{
		Segments:    meta.NewSegmentsInfo(),
		Collections: typeutil.NewConcurrentMap[UniqueID, *meta.CollectionInfo](),

		IndexCatalog: im,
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
				{Name: "bm25_fn", OutputFieldIds: []int64{102}},
			},
		},
	}
	m.Collections.Insert(collID, collInfo)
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
		catalog.EXPECT().CreateSegmentIndex(mock.Anything, mock.Anything).Return(nil).Once()
		scheduler.EXPECT().Enqueue(mock.Anything).Return().Once()

		err := inspector.createIndexesForSegment(ctx, segment)
		assert.NoError(t, err)
		assert.Contains(t, im.GetSegmentIndexes(collID, segment.GetID()), UniqueID(5))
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
		catalog.EXPECT().CreateSegmentIndex(mock.Anything, mock.Anything).Return(nil).Once()
		scheduler.EXPECT().Enqueue(mock.Anything).Return().Once()

		err := inspector.createIndexesForSegment(ctx, segment)
		assert.NoError(t, err)
		assert.Contains(t, im.GetSegmentIndexes(collID, segment.GetID()), UniqueID(7))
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
					{FieldID: 0, ChildFields: []int64{100, 101, 102}},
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
			catalog.EXPECT().CreateSegmentIndex(mock.Anything, mock.Anything).Return(nil).Times(3)
			scheduler.EXPECT().Enqueue(mock.Anything).Return().Times(3)

			err := inspector.createIndexesForSegment(ctx, segment)
			assert.NoError(t, err)
			segIndexes := im.GetSegmentIndexes(collID, segment.GetID())
			assert.Contains(t, segIndexes, UniqueID(8))
			assert.Contains(t, segIndexes, UniqueID(15))
			assert.Contains(t, segIndexes, UniqueID(16))
			assert.NotContains(t, segIndexes, UniqueID(9))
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
		assert.NotContains(t, im.GetSegmentIndexes(unresolvableCollID, segment.GetID()), UniqueID(10))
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
		assert.NotContains(t, im.GetSegmentIndexes(collID, segment.GetID()), UniqueID(11))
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
		catalog.EXPECT().CreateSegmentIndex(mock.Anything, mock.Anything).Return(nil).Once()
		scheduler.EXPECT().Enqueue(mock.Anything).Return().Once()

		err := inspector.createIndexesForSegment(ctx, segment)
		assert.NoError(t, err)
		assert.Contains(t, im.GetSegmentIndexes(collID, segment.GetID()), UniqueID(12))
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
		assert.NotContains(t, im.GetSegmentIndexes(collID, segment.GetID()), UniqueID(13))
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
		catalog.EXPECT().CreateSegmentIndex(mock.Anything, mock.Anything).Return(nil).Once()
		scheduler.EXPECT().Enqueue(mock.Anything).Return().Once()

		err := inspector.createIndexesForSegment(ctx, segment)
		assert.NoError(t, err)
		assert.Contains(t, im.GetSegmentIndexes(collID, segment.GetID()), UniqueID(14))
	})
}
