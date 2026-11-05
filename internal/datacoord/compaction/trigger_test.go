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

package compaction

import (
	"context"
	"maps"
	"math"
	"sort"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/policy"
	ctask "github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/view"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/lifetime"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// wantBucket is a lightweight assertion helper describing the expected
// output of a single compactionBucket produced by generatePlans.
type wantBucket struct {
	segmentIDs []int64
	maxSize    int64
}

type spyCompactionInspector struct {
	t       *testing.T
	spyChan chan *datapb.CompactionPlan
	meta    *meta.Meta
}

// getCompactionTasksNum implements CompactionInspector.
func (h *spyCompactionInspector) getCompactionTasksNum(filters ...compactionTaskFilter) int {
	return 0
}

func (h *spyCompactionInspector) GetCompactionTasksNumBySignalID(signalID int64) int {
	return 0
}

func (h *spyCompactionInspector) GetCompactionInfo(ctx context.Context, signalID int64) *policy.CompactionInfo {
	return nil
}

var _ CompactionInspector = (*spyCompactionInspector)(nil)

func (h *spyCompactionInspector) RemoveTasksByChannel(channel string) {}

// enqueueCompaction start to execute plan and return immediately
func (h *spyCompactionInspector) EnqueueCompaction(task *datapb.CompactionTask) error {
	t := ctask.NewMixCompactionTask(task, nil, h.meta, nil, index.NewTestVersionManager())
	alloc := newMock0Allocator(h.t)
	t.Allocator = alloc
	plan, err := t.BuildCompactionRequest()
	h.spyChan <- plan
	return err
}

func (h *spyCompactionInspector) checkAndSetSegmentStating(channel string, segmentID int64) bool {
	return false
}

// isFull return true if the task pool is full
func (h *spyCompactionInspector) isFull() bool {
	return false
}

func (h *spyCompactionInspector) getRemainingCapacity() int {
	return -1
}

func (h *spyCompactionInspector) Start() {}

func (h *spyCompactionInspector) Stop() {}

var _ CompactionInspector = (*spyCompactionInspector)(nil)

func Test_compactionTrigger_force_without_index(t *testing.T) {
	catalog := mocks.NewDataCoordCatalog(t)
	catalog.EXPECT().AlterSegments(mock.Anything, mock.Anything).Return(nil).Maybe()

	collectionID := int64(11)
	binlogs := []*datapb.FieldBinlog{
		{
			Binlogs: []*datapb.Binlog{
				{EntriesNum: 5, LogID: 1},
			},
		},
	}
	deltaLogs := []*datapb.FieldBinlog{
		{
			Binlogs: []*datapb.Binlog{
				{EntriesNum: 5, LogID: 1},
			},
		},
	}

	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{
				FieldID:  101,
				DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{
						Key:   common.DimKey,
						Value: "128",
					},
				},
			},
		},
	}

	segInfo := &datapb.SegmentInfo{
		ID:             1,
		CollectionID:   collectionID,
		PartitionID:    1,
		LastExpireTime: 100,
		NumOfRows:      100,
		MaxRowNum:      300,
		InsertChannel:  "ch1",
		State:          commonpb.SegmentState_Flushed,
		Binlogs:        binlogs,
		Deltalogs:      deltaLogs,
		IsSorted:       true,
	}
	metaStore := metacache.NewMetaStore(catalog)
	metaStore.PutCollection(&meta.CollectionInfo{
		ID:     collectionID,
		Schema: schema,
	})
	im := &index.IndexMeta{
		SegmentIndexes: typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
		Indexes:        map[UniqueID]map[UniqueID]*model.Index{},
	}
	m := &meta.Meta{
		Segments: meta.NewSegmentsInfoWithSegments(map[int64]*meta.SegmentInfo{
			1: {
				SegmentInfo: segInfo,
			},
		}),
		MetaStore: metaStore,
	}

	inspector := &spyCompactionInspector{t: t, spyChan: make(chan *datapb.CompactionPlan, 1), meta: m}
	tr := &compactionTrigger{
		meta:          m,
		indexMeta:     im,
		handler:       meta.NewMockHandlerWithMeta(m),
		allocator:     newMock0Allocator(t),
		Signals:       make(chan *CompactionSignal, 100),
		manualSignals: make(chan *CompactionSignal, 100),
		inspector:     inspector,
		globalTrigger: nil,
		closeCh:       lifetime.NewSafeChan(),
		testingOnly:   true,
	}
	tr.closeWaiter.Add(1)
	go func() {
		defer tr.closeWaiter.Done()
		tr.work()
	}()
	defer tr.Stop()

	_, err := tr.TriggerCompaction(context.TODO(), NewCompactionSignal().WithCollectionID(collectionID).WithIsForce(true))
	assert.NoError(t, err)

	select {
	case val := <-inspector.spyChan:
		assert.Equal(t, 1, len(val.SegmentBinlogs))
		return
	case <-time.After(3 * time.Second):
		assert.Fail(t, "failed to get plan")
		return
	}
}

func Test_compactionTrigger_force(t *testing.T) {
	paramtable.Init()
	type fields struct {
		meta          *meta.Meta
		allocator     allocator.Allocator
		signals       chan *CompactionSignal
		inspector     CompactionInspector
		globalTrigger *time.Ticker
	}

	catalog := mocks.NewDataCoordCatalog(t)
	catalog.EXPECT().AlterSegments(mock.Anything, mock.Anything).Return(nil).Maybe()

	vecFieldID := int64(201)
	indexID := int64(1001)

	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{
				FieldID:  vecFieldID,
				DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{
						Key:   common.DimKey,
						Value: "128",
					},
				},
			},
		},
	}

	mock0Allocator := newMock0Allocator(t)

	seg1 := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             1,
			CollectionID:   2,
			PartitionID:    1,
			LastExpireTime: 100,
			NumOfRows:      100,
			MaxRowNum:      300,
			InsertChannel:  "ch1",
			State:          commonpb.SegmentState_Flushed,
			Binlogs: []*datapb.FieldBinlog{
				{
					Binlogs: []*datapb.Binlog{
						{EntriesNum: 5, LogID: 1},
					},
				},
			},
			Deltalogs: []*datapb.FieldBinlog{
				{
					Binlogs: []*datapb.Binlog{
						{EntriesNum: 5, LogID: 1},
					},
				},
			},
			IsSorted: true,
		},
	}

	seg2 := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             2,
			CollectionID:   2,
			PartitionID:    1,
			LastExpireTime: 100,
			NumOfRows:      100,
			MaxRowNum:      300,
			InsertChannel:  "ch1",
			State:          commonpb.SegmentState_Flushed,
			Binlogs: []*datapb.FieldBinlog{
				{
					Binlogs: []*datapb.Binlog{
						{EntriesNum: 5, LogID: 2},
					},
				},
			},
			Deltalogs: []*datapb.FieldBinlog{
				{
					Binlogs: []*datapb.Binlog{
						{EntriesNum: 5, LogID: 2},
					},
				},
			},
			IsSorted: true,
		},
	}

	seg3 := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             3,
			CollectionID:   1111,
			PartitionID:    1,
			LastExpireTime: 100,
			NumOfRows:      100,
			MaxRowNum:      300,
			InsertChannel:  "ch1",
			State:          commonpb.SegmentState_Flushed,
			IsSorted:       true,
		},
	}

	metaStore := metacache.NewMetaStore(nil)
	metaStore.PutCollection(&meta.CollectionInfo{
		ID:     2,
		Schema: schema,
		Properties: []*commonpb.KeyValuePair{
			{Key: common.CollectionTTLConfigKey, Value: "0"},
		},
	})
	metaStore.PutCollection(&meta.CollectionInfo{
		ID: 1111,
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{
					FieldID:  vecFieldID,
					DataType: schemapb.DataType_FloatVector,
					TypeParams: []*commonpb.KeyValuePair{
						{
							Key:   common.DimKey,
							Value: "128",
						},
					},
				},
			},
		},
		Properties: []*commonpb.KeyValuePair{
			{Key: common.CollectionTTLConfigKey, Value: "error"},
		},
	})
	metaStore.PutCollection(&meta.CollectionInfo{
		ID: 1000,
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{
					FieldID:  vecFieldID,
					DataType: schemapb.DataType_FloatVector,
					TypeParams: []*commonpb.KeyValuePair{
						{
							Key:   common.DimKey,
							Value: "128",
						},
					},
				},
			},
		},
	})
	// error (has no vector field)
	metaStore.PutCollection(&meta.CollectionInfo{
		ID: 2000,
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{
					FieldID:  vecFieldID,
					DataType: schemapb.DataType_Int16,
				},
			},
		},
	})
	// error (has no dim)
	metaStore.PutCollection(&meta.CollectionInfo{
		ID: 3000,
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{
					FieldID:  vecFieldID,
					DataType: schemapb.DataType_FloatVector,
					TypeParams: []*commonpb.KeyValuePair{
						{},
					},
				},
			},
		},
	})
	// error (dim parse fail)
	metaStore.PutCollection(&meta.CollectionInfo{
		ID: 4000,
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{
					FieldID:  vecFieldID,
					DataType: schemapb.DataType_FloatVector,
					TypeParams: []*commonpb.KeyValuePair{
						{
							Key:   common.DimKey,
							Value: "128error",
						},
					},
				},
			},
		},
	})
	metaStore.PutCollection(&meta.CollectionInfo{
		ID: 10000,
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{
					FieldID:  vecFieldID,
					DataType: schemapb.DataType_FloatVector,
					TypeParams: []*commonpb.KeyValuePair{
						{
							Key:   common.DimKey,
							Value: "128",
						},
					},
				},
			},
		},
	})
	im := &index.IndexMeta{
		SegmentIndexes: typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
		Indexes: map[UniqueID]map[UniqueID]*model.Index{
			2: {
				indexID: {
					TenantID:     "",
					CollectionID: 2,
					FieldID:      vecFieldID,
					IndexID:      indexID,
					IndexName:    "_default_idx",
					IsDeleted:    false,
					CreateTime:   0,
					TypeParams:   nil,
					IndexParams: []*commonpb.KeyValuePair{
						{
							Key:   common.IndexTypeKey,
							Value: "HNSW",
						},
					},
					IsAutoIndex:     false,
					UserIndexParams: nil,
				},
			},
			1000: {
				indexID: {
					TenantID:     "",
					CollectionID: 1000,
					FieldID:      vecFieldID,
					IndexID:      indexID,
					IndexName:    "_default_idx",
					IsDeleted:    false,
					CreateTime:   0,
					TypeParams:   nil,
					IndexParams: []*commonpb.KeyValuePair{
						{
							Key:   common.IndexTypeKey,
							Value: "DISKANN",
						},
					},
					IsAutoIndex:     false,
					UserIndexParams: nil,
				},
			},
		},
	}
	segIdx1 := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
	segIdx1.Insert(indexID, &model.SegmentIndex{
		SegmentID:           1,
		CollectionID:        2,
		PartitionID:         1,
		NumRows:             100,
		IndexID:             indexID,
		BuildID:             1,
		NodeID:              0,
		IndexVersion:        1,
		IndexState:          commonpb.IndexState_Finished,
		FailReason:          "",
		IsDeleted:           false,
		CreatedUTCTime:      0,
		IndexFileKeys:       nil,
		IndexSerializedSize: 0,
		WriteHandoff:        false,
	})
	segIdx2 := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
	segIdx2.Insert(indexID, &model.SegmentIndex{
		SegmentID:           2,
		CollectionID:        2,
		PartitionID:         1,
		NumRows:             100,
		IndexID:             indexID,
		BuildID:             2,
		NodeID:              0,
		IndexVersion:        1,
		IndexState:          commonpb.IndexState_Finished,
		FailReason:          "",
		IsDeleted:           false,
		CreatedUTCTime:      0,
		IndexFileKeys:       nil,
		IndexSerializedSize: 0,
		WriteHandoff:        false,
	})
	segIdx3 := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
	segIdx3.Insert(indexID, &model.SegmentIndex{
		SegmentID:           3,
		CollectionID:        1111,
		PartitionID:         1,
		NumRows:             100,
		IndexID:             indexID,
		BuildID:             3,
		NodeID:              0,
		IndexVersion:        1,
		IndexState:          commonpb.IndexState_Finished,
		FailReason:          "",
		IsDeleted:           false,
		CreatedUTCTime:      0,
		IndexFileKeys:       nil,
		IndexSerializedSize: 0,
		WriteHandoff:        false,
	})
	im.SegmentIndexes.Insert(1, segIdx1)
	im.SegmentIndexes.Insert(2, segIdx2)
	im.SegmentIndexes.Insert(3, segIdx3)

	tests := []struct {
		name         string
		fields       fields
		collectionID UniqueID
		wantErr      bool
		wantSegIDs   []int64
		wantPlans    []*datapb.CompactionPlan
	}{
		{
			"test force compaction",
			fields{
				&meta.Meta{
					Segments: meta.NewSegmentsInfoWithSegments(map[int64]*meta.SegmentInfo{
						1: seg1,
						2: seg2,
						3: seg3,
					}),
					IndexCatalog: im,
					MetaStore:    metaStore,
				},
				mock0Allocator,
				nil,
				&spyCompactionInspector{t: t, spyChan: make(chan *datapb.CompactionPlan, 1)},
				nil,
			},
			2,
			false,
			[]int64{
				1, 2,
			},
			nil,
		},
	}
	for _, tt := range tests {
		tt.fields.inspector.(*spyCompactionInspector).meta = tt.fields.meta
		t.Run(tt.name, func(t *testing.T) {
			tr := &compactionTrigger{
				meta:          tt.fields.meta,
				indexMeta:     im,
				handler:       meta.NewMockHandlerWithMeta(tt.fields.meta),
				allocator:     tt.fields.allocator,
				Signals:       make(chan *CompactionSignal, 100),
				manualSignals: make(chan *CompactionSignal, 100),
				inspector:     tt.fields.inspector,
				globalTrigger: tt.fields.globalTrigger,
				closeCh:       lifetime.NewSafeChan(),
				testingOnly:   true,
			}
			tr.closeWaiter.Add(1)
			go func() {
				defer tr.closeWaiter.Done()
				tr.work()
			}()
			defer tr.Stop()
			_, err := tr.TriggerCompaction(context.TODO(), NewCompactionSignal().WithCollectionID(tt.collectionID).WithIsForce(true))
			assert.Equal(t, tt.wantErr, err != nil)
			spy := (tt.fields.inspector).(*spyCompactionInspector)
			select {
			case plan := <-spy.spyChan:
				assert.Equal(t, 2, len(plan.SegmentBinlogs))
			case <-time.After(3 * time.Second):
				assert.Fail(t, "timeout waiting for plan")
				return
			}
		})

		t.Run(tt.name+" with DiskANN index", func(t *testing.T) {
			for _, segment := range tt.fields.meta.Segments.GetSegments() {
				// Collection 1000 means it has DiskANN index
				segment.CollectionID = 1000
				tt.fields.meta.Segments.SetSegment(segment.GetID(), segment)
			}
			tr := &compactionTrigger{
				meta:          tt.fields.meta,
				indexMeta:     im,
				handler:       meta.NewMockHandlerWithMeta(tt.fields.meta),
				allocator:     tt.fields.allocator,
				Signals:       make(chan *CompactionSignal, 100),
				manualSignals: make(chan *CompactionSignal, 100),
				inspector:     tt.fields.inspector,
				globalTrigger: tt.fields.globalTrigger,
				closeCh:       lifetime.NewSafeChan(),
				testingOnly:   true,
			}
			tr.closeWaiter.Add(1)
			go func() {
				defer tr.closeWaiter.Done()
				tr.work()
			}()
			defer tr.Stop()
			tt.collectionID = 1000
			_, err := tr.TriggerCompaction(context.TODO(), NewCompactionSignal().WithCollectionID(tt.collectionID).WithIsForce(true))
			assert.Equal(t, tt.wantErr, err != nil)
			// expect max row num =  2048*1024*1024/(128*4) = 4194304
			// assert.EqualValues(t, 4194304, tt.fields.meta.segments.GetSegments()[0].MaxRowNum)
			spy := (tt.fields.inspector).(*spyCompactionInspector)
			select {
			case plan := <-spy.spyChan:
				assert.NotNil(t, plan)
				assert.Equal(t, 3, len(plan.SegmentBinlogs))
			case <-time.After(3 * time.Second):
				assert.Fail(t, "timeout waiting for plans")
			}
		})

		t.Run(tt.name+" with getCompact error", func(t *testing.T) {
			for _, segment := range tt.fields.meta.Segments.GetSegments() {
				segment.CollectionID = 1111
			}
			tr := &compactionTrigger{
				meta:          tt.fields.meta,
				indexMeta:     im,
				handler:       meta.NewMockHandlerWithMeta(tt.fields.meta),
				allocator:     tt.fields.allocator,
				Signals:       make(chan *CompactionSignal, 100),
				manualSignals: make(chan *CompactionSignal, 100),
				inspector:     tt.fields.inspector,
				globalTrigger: tt.fields.globalTrigger,
				closeCh:       lifetime.NewSafeChan(),
				testingOnly:   true,
			}
			tr.closeWaiter.Add(1)
			go func() {
				defer tr.closeWaiter.Done()
				tr.work()
			}()
			defer tr.Stop()

			{
				// test getCompactTime fail for handle global signal
				signal := NewCompactionSignal().WithCollectionID(1111).WithIsForce(true)
				tr.TriggerCompaction(context.TODO(), signal)

				spy := (tt.fields.inspector).(*spyCompactionInspector)
				hasPlan := true
				select {
				case <-spy.spyChan:
					hasPlan = true
				case <-time.After(2 * time.Second):
					hasPlan = false
				}
				assert.Equal(t, false, hasPlan)
			}

			{
				// test getCompactTime fail for handle signal
				signal := NewCompactionSignal().WithCollectionID(1111).WithIsForce(true).WithSegmentIDs(3)
				tr.TriggerCompaction(context.TODO(), signal)

				spy := (tt.fields.inspector).(*spyCompactionInspector)
				hasPlan := true
				select {
				case <-spy.spyChan:
					hasPlan = true
				case <-time.After(2 * time.Second):
					hasPlan = false
				}
				assert.Equal(t, false, hasPlan)
			}
		})
	}
}

// test force compaction with too many Segment
func Test_compactionTrigger_force_maxSegmentLimit(t *testing.T) {
	type fields struct {
		meta          *meta.Meta
		allocator     allocator.Allocator
		signals       chan *CompactionSignal
		inspector     CompactionInspector
		globalTrigger *time.Ticker
	}
	type args struct {
		collectionID int64
		compactTime  *view.CompactTime
	}
	vecFieldID := int64(201)
	segmentInfos := meta.NewSegmentsInfo(metacache.NewMetaStore(nil))

	indexMeta := index.NewSegmentIndexMeta(nil)
	indexMeta.Indexes = map[UniqueID]map[UniqueID]*model.Index{
		2: {
			meta.IndexID: {
				TenantID:     "",
				CollectionID: 2,
				FieldID:      vecFieldID,
				IndexID:      meta.IndexID,
				IndexName:    "_default_idx",
				IsDeleted:    false,
				CreateTime:   0,
				TypeParams:   nil,
				IndexParams: []*commonpb.KeyValuePair{
					{
						Key:   common.IndexTypeKey,
						Value: "HNSW",
					},
				},
				IsAutoIndex:     false,
				UserIndexParams: nil,
			},
		},
	}

	nSegments := 50
	for i := UniqueID(0); i < UniqueID(nSegments); i++ {
		info := &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:             i,
				CollectionID:   2,
				PartitionID:    1,
				LastExpireTime: 100,
				NumOfRows:      100,
				MaxRowNum:      300000,
				InsertChannel:  "ch1",
				State:          commonpb.SegmentState_Flushed,
				Binlogs: []*datapb.FieldBinlog{
					{
						Binlogs: []*datapb.Binlog{
							{EntriesNum: 5, LogPath: "log1"},
						},
					},
				},
				Deltalogs: []*datapb.FieldBinlog{
					{
						Binlogs: []*datapb.Binlog{
							{EntriesNum: 5, LogPath: "deltalog1"},
						},
					},
				},
				IsSorted: true,
			},
		}

		indexMeta.UpdateSegmentIndex(&model.SegmentIndex{
			SegmentID:    i,
			CollectionID: 2,
			PartitionID:  1,
			NumRows:      100,
			IndexID:      meta.IndexID,
			BuildID:      i,
			NodeID:       0,
			IndexVersion: 1,
			IndexState:   commonpb.IndexState_Finished,
		})

		segmentInfos.SetSegment(i, info)
	}

	mock0Allocator := meta.NewMockAllocator(t)

	metaStore := metacache.NewMetaStore(nil)
	metaStore.PutCollection(&meta.CollectionInfo{
		ID: 2,
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{
					FieldID:  vecFieldID,
					DataType: schemapb.DataType_FloatVector,
					TypeParams: []*commonpb.KeyValuePair{
						{
							Key:   common.DimKey,
							Value: "128",
						},
					},
				},
			},
		},
	})

	tests := []struct {
		name      string
		fields    fields
		args      args
		wantErr   bool
		wantPlans []*datapb.CompactionPlan
	}{
		{
			"test many segments",
			fields{
				&meta.Meta{
					Segments: segmentInfos,

					MetaStore:    metaStore,
					IndexCatalog: indexMeta,
				},
				mock0Allocator,
				nil,
				&spyCompactionInspector{t: t, spyChan: make(chan *datapb.CompactionPlan, nSegments)},
				nil,
			},
			args{
				2,
				&view.CompactTime{},
			},
			false,
			[]*datapb.CompactionPlan{
				{
					PlanID: 2,
					SegmentBinlogs: []*datapb.CompactionSegmentBinlogs{
						{
							SegmentID: 1,
							FieldBinlogs: []*datapb.FieldBinlog{
								{
									Binlogs: []*datapb.Binlog{
										{EntriesNum: 5, LogPath: "log1"},
									},
								},
							},
							Field2StatslogPaths: nil,
							Deltalogs: []*datapb.FieldBinlog{
								{
									Binlogs: []*datapb.Binlog{
										{EntriesNum: 5, LogPath: "deltalog1"},
									},
								},
							},
							IsSorted: true,
						},
						{
							SegmentID: 2,
							FieldBinlogs: []*datapb.FieldBinlog{
								{
									Binlogs: []*datapb.Binlog{
										{EntriesNum: 5, LogPath: "log2"},
									},
								},
							},
							Field2StatslogPaths: nil,
							Deltalogs: []*datapb.FieldBinlog{
								{
									Binlogs: []*datapb.Binlog{
										{EntriesNum: 5, LogPath: "deltalog2"},
									},
								},
							},
							IsSorted: true,
						},
					},
					BeginLogID:         100,
					PreAllocatedLogIDs: &datapb.IDRange{Begin: 200, End: 2000},
					StartTime:          3,
					Type:               datapb.CompactionType_MixCompaction,
					Channel:            "ch1",
					MaxSize:            1342177280,
				},
			},
		},
	}
	for _, tt := range tests {
		(tt.fields.inspector).(*spyCompactionInspector).meta = tt.fields.meta
		t.Run(tt.name, func(t *testing.T) {
			tr := &compactionTrigger{
				meta:          tt.fields.meta,
				indexMeta:     indexMeta,
				handler:       meta.NewMockHandlerWithMeta(tt.fields.meta),
				allocator:     tt.fields.allocator,
				Signals:       make(chan *CompactionSignal, 100),
				manualSignals: make(chan *CompactionSignal, 100),
				inspector:     tt.fields.inspector,
				globalTrigger: tt.fields.globalTrigger,
				closeCh:       lifetime.NewSafeChan(),
				testingOnly:   true,
			}
			tr.closeWaiter.Add(1)
			go func() {
				defer tr.closeWaiter.Done()
				tr.work()
			}()
			defer tr.Stop()
			_, err := tr.TriggerCompaction(context.TODO(), NewCompactionSignal().WithCollectionID(tt.args.collectionID).WithIsForce(true))
			assert.Equal(t, tt.wantErr, err != nil)
			spy := (tt.fields.inspector).(*spyCompactionInspector)

			select {
			case plan := <-spy.spyChan:
				assert.NotEmpty(t, plan)
				assert.Equal(t, nSegments, len(plan.SegmentBinlogs))
			case <-time.After(2 * time.Second):
				assert.Fail(t, "timeout")
			}
		})
	}
}

// Test no compaction selection
func Test_compactionTrigger_noplan(t *testing.T) {
	type fields struct {
		meta          *meta.Meta
		allocator     allocator.Allocator
		signals       chan *CompactionSignal
		inspector     CompactionInspector
		globalTrigger *time.Ticker
	}
	type args struct {
		collectionID int64
		compactTime  *view.CompactTime
	}
	vecFieldID := int64(201)
	mock0Allocator := meta.NewMockAllocator(t)
	im := index.NewSegmentIndexMeta(nil)
	im.Indexes[2] = make(map[UniqueID]*model.Index)

	metaStore := metacache.NewMetaStore(nil)
	metaStore.PutCollection(&meta.CollectionInfo{
		ID: 2,
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{
					FieldID:  vecFieldID,
					DataType: schemapb.DataType_FloatVector,
					TypeParams: []*commonpb.KeyValuePair{
						{
							Key:   common.DimKey,
							Value: "128",
						},
					},
				},
			},
		},
	})

	tests := []struct {
		name      string
		fields    fields
		args      args
		wantErr   bool
		wantPlans []*datapb.CompactionPlan
	}{
		{
			"test no plan",
			fields{
				&meta.Meta{
					IndexCatalog: im,
					// 4 segment

					Segments: meta.NewSegmentsInfoWithSegments(map[int64]*meta.SegmentInfo{
						1: {
							SegmentInfo: &datapb.SegmentInfo{
								ID:             1,
								CollectionID:   2,
								PartitionID:    1,
								LastExpireTime: 100,
								NumOfRows:      200,
								MaxRowNum:      300,
								InsertChannel:  "ch1",
								State:          commonpb.SegmentState_Flushed,
								Binlogs: []*datapb.FieldBinlog{
									{
										Binlogs: []*datapb.Binlog{
											{EntriesNum: 5, LogPath: "log1", LogSize: 100, MemorySize: 100},
										},
									},
								},
							},
							LastFlushTime: time.Now(),
						},
						2: {
							SegmentInfo: &datapb.SegmentInfo{
								ID:             2,
								CollectionID:   2,
								PartitionID:    1,
								LastExpireTime: 100,
								NumOfRows:      200,
								MaxRowNum:      300,
								InsertChannel:  "ch1",
								State:          commonpb.SegmentState_Flushed,
								Binlogs: []*datapb.FieldBinlog{
									{
										Binlogs: []*datapb.Binlog{
											{EntriesNum: 5, LogPath: "log2", LogSize: Params.DataCoordCfg.SegmentMaxSize.GetAsInt64()*1024*1024 - 1, MemorySize: Params.DataCoordCfg.SegmentMaxSize.GetAsInt64()*1024*1024 - 1},
										},
									},
								},
								Deltalogs: []*datapb.FieldBinlog{
									{
										Binlogs: []*datapb.Binlog{
											{EntriesNum: 5, LogPath: "deltalog2"},
										},
									},
								},
							},
							LastFlushTime: time.Now(),
						},
					}),
					MetaStore: metaStore,
				},
				mock0Allocator,
				make(chan *CompactionSignal, 1),
				&spyCompactionInspector{t: t, spyChan: make(chan *datapb.CompactionPlan, 1)},
				nil,
			},
			args{
				2,
				&view.CompactTime{},
			},
			false,
			nil,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tr := &compactionTrigger{
				meta:          tt.fields.meta,
				indexMeta:     im,
				handler:       meta.NewMockHandlerWithMeta(tt.fields.meta),
				allocator:     tt.fields.allocator,
				Signals:       make(chan *CompactionSignal, 100),
				inspector:     tt.fields.inspector,
				globalTrigger: tt.fields.globalTrigger,
				closeCh:       lifetime.NewSafeChan(),
				testingOnly:   true,
			}
			tr.Start()
			defer tr.Stop()
			_, err := tr.TriggerCompaction(context.TODO(), NewCompactionSignal())
			assert.Equal(t, tt.wantErr, err != nil)
			spy := (tt.fields.inspector).(*spyCompactionInspector)
			select {
			case val := <-spy.spyChan:
				assert.Fail(t, "we expect no compaction generated", val)
				return
			case <-time.After(3 * time.Second):
				return
			}
		})
	}
}

func mockSegment(segID, rows, deleteRows, sizeInMB int64) *datapb.SegmentInfo {
	return &datapb.SegmentInfo{
		ID:             segID,
		CollectionID:   2,
		PartitionID:    1,
		LastExpireTime: 100,
		NumOfRows:      sizeInMB,
		MaxRowNum:      150,
		InsertChannel:  "ch1",
		State:          commonpb.SegmentState_Flushed,
		Binlogs: []*datapb.FieldBinlog{
			{
				Binlogs: []*datapb.Binlog{
					{EntriesNum: rows, LogPath: "log1", LogSize: 100 * 1024 * 1024, MemorySize: sizeInMB * 1024 * 1024},
				},
			},
		},
		Deltalogs: []*datapb.FieldBinlog{
			{
				Binlogs: []*datapb.Binlog{
					{EntriesNum: deleteRows, LogPath: "deltalog1"},
				},
			},
		},
		IsSorted: true,
	}
}

func mockSegmentsInfo(sizeInMB ...int64) *meta.SegmentsInfo {
	segments := make(map[int64]*meta.SegmentInfo, len(sizeInMB))
	for i, size := range sizeInMB {
		segId := int64(i + 1)
		info := &meta.SegmentInfo{
			SegmentInfo:   mockSegment(segId, size, 1, size),
			LastFlushTime: time.Now().Add(-100 * time.Minute),
		}
		segments[segId] = info
	}
	return meta.NewSegmentsInfoWithSegments(segments)
}

// Test compaction with prioritized candi
func Test_compactionTrigger_PrioritizedCandi(t *testing.T) {
	Params.Save(Params.DataCoordCfg.TwoTierCompaction.Key, "true")
	defer Params.Save(Params.DataCoordCfg.TwoTierCompaction.Key, "false")

	type fields struct {
		meta          *meta.Meta
		allocator     allocator.Allocator
		signals       chan *CompactionSignal
		inspector     CompactionInspector
		globalTrigger *time.Ticker
	}
	vecFieldID := int64(201)

	mock0Allocator := meta.NewMockAllocator(t)

	genSegIndex := func(segID, indexID UniqueID, numRows int64) *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex] {
		segIdx := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
		segIdx.Insert(indexID, &model.SegmentIndex{
			SegmentID:    segID,
			CollectionID: 2,
			PartitionID:  1,
			NumRows:      numRows,
			IndexID:      indexID,
			BuildID:      segID,
			NodeID:       0,
			IndexVersion: 1,
			IndexState:   commonpb.IndexState_Finished,
		})
		return segIdx
	}

	metaStore := metacache.NewMetaStore(nil)
	metaStore.PutCollection(&meta.CollectionInfo{
		ID: 2,
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{
					FieldID:  vecFieldID,
					DataType: schemapb.DataType_FloatVector,
					TypeParams: []*commonpb.KeyValuePair{
						{
							Key:   common.DimKey,
							Value: "128",
						},
					},
				},
			},
		},
	})

	im := &index.IndexMeta{
		SegmentIndexes: typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
		Indexes: map[UniqueID]map[UniqueID]*model.Index{
			2: {
				meta.IndexID: {
					TenantID:     "",
					CollectionID: 2,
					FieldID:      vecFieldID,
					IndexID:      meta.IndexID,
					IndexName:    "_default_idx",
					IsDeleted:    false,
					CreateTime:   0,
					TypeParams:   nil,
					IndexParams: []*commonpb.KeyValuePair{
						{
							Key:   common.IndexTypeKey,
							Value: "HNSW",
						},
					},
					IsAutoIndex:     false,
					UserIndexParams: nil,
				},
			},
		},
	}
	im.SegmentIndexes.Insert(1, genSegIndex(1, meta.IndexID, 20))
	im.SegmentIndexes.Insert(2, genSegIndex(2, meta.IndexID, 20))
	im.SegmentIndexes.Insert(3, genSegIndex(3, meta.IndexID, 20))
	im.SegmentIndexes.Insert(4, genSegIndex(4, meta.IndexID, 20))
	im.SegmentIndexes.Insert(5, genSegIndex(5, meta.IndexID, 20))
	im.SegmentIndexes.Insert(6, genSegIndex(6, meta.IndexID, 20))
	tests := []struct {
		name      string
		fields    fields
		wantErr   bool
		wantPlans []*datapb.CompactionPlan
	}{
		{
			"test small segment",
			fields{
				&meta.Meta{
					// 8 small segments

					Segments:     mockSegmentsInfo(20, 20, 20, 20, 20, 20),
					IndexCatalog: im,
					MetaStore:    metaStore,
				},
				mock0Allocator,
				make(chan *CompactionSignal, 1),
				&spyCompactionInspector{t: t, spyChan: make(chan *datapb.CompactionPlan, 1)},
				nil,
			},
			false,
			nil,
		},
	}
	for _, tt := range tests {
		(tt.fields.inspector).(*spyCompactionInspector).meta = tt.fields.meta
		t.Run(tt.name, func(t *testing.T) {
			tt.fields.meta.MetaStore.LoadChannelCheckpoints(map[string]*msgpb.MsgPosition{
				"ch1": {
					Timestamp: tsoutil.ComposeTSByTime(time.Now()),
					MsgID:     []byte{1, 2, 3, 4},
				},
			})
			tr := &compactionTrigger{
				meta:          tt.fields.meta,
				indexMeta:     im,
				handler:       meta.NewMockHandlerWithMeta(tt.fields.meta),
				allocator:     tt.fields.allocator,
				Signals:       make(chan *CompactionSignal, 100),
				inspector:     tt.fields.inspector,
				globalTrigger: tt.fields.globalTrigger,
				closeCh:       lifetime.NewSafeChan(),
				testingOnly:   true,
			}
			tr.Start()
			defer tr.Stop()
			_, err := tr.TriggerCompaction(context.TODO(), NewCompactionSignal())
			assert.Equal(t, tt.wantErr, err != nil)
			spy := (tt.fields.inspector).(*spyCompactionInspector)
			select {
			case val := <-spy.spyChan:
				assert.Fail(t, "we expect no compaction generated", val)
				return
			case <-time.After(3 * time.Second):
				// All 6 segments are fragments (residual size far below
				// the fragment threshold), but their count stays under
				// MaxFragmentsPerGroup, so the two-tier algorithm emits
				// no bucket for them.
				return
			}
		})
	}
}

// Test compaction with small candi
func Test_compactionTrigger_SmallCandi(t *testing.T) {
	Params.Save(Params.DataCoordCfg.TwoTierCompaction.Key, "true")
	defer Params.Save(Params.DataCoordCfg.TwoTierCompaction.Key, "false")

	type fields struct {
		meta          *meta.Meta
		allocator     allocator.Allocator
		signals       chan *CompactionSignal
		inspector     CompactionInspector
		globalTrigger *time.Ticker
	}
	type args struct {
		collectionID int64
		compactTime  *view.CompactTime
	}
	vecFieldID := int64(201)
	mock0Allocator := meta.NewMockAllocator(t)

	genSegIndex := func(segID, indexID UniqueID, numRows int64) *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex] {
		segIdx := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
		segIdx.Insert(indexID, &model.SegmentIndex{
			SegmentID:    segID,
			CollectionID: 2,
			PartitionID:  1,
			NumRows:      numRows,
			IndexID:      indexID,
			BuildID:      segID,
			NodeID:       0,
			IndexVersion: 1,
			IndexState:   commonpb.IndexState_Finished,
		})
		return segIdx
	}

	metaStore := metacache.NewMetaStore(nil)
	metaStore.PutCollection(&meta.CollectionInfo{
		ID: 2,
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{
					FieldID:  vecFieldID,
					DataType: schemapb.DataType_FloatVector,
				},
			},
		},
	})

	im := &index.IndexMeta{
		SegmentIndexes: typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
		Indexes: map[UniqueID]map[UniqueID]*model.Index{
			2: {
				meta.IndexID: {
					TenantID:     "",
					CollectionID: 2,
					FieldID:      vecFieldID,
					IndexID:      meta.IndexID,
					IndexName:    "_default_idx",
					IsDeleted:    false,
					CreateTime:   0,
					TypeParams:   nil,
					IndexParams: []*commonpb.KeyValuePair{
						{
							Key:   common.IndexTypeKey,
							Value: "HNSW",
						},
					},
					IsAutoIndex:     false,
					UserIndexParams: nil,
				},
			},
		},
	}
	im.SegmentIndexes.Insert(1, genSegIndex(1, meta.IndexID, 20))
	im.SegmentIndexes.Insert(2, genSegIndex(2, meta.IndexID, 20))
	im.SegmentIndexes.Insert(3, genSegIndex(3, meta.IndexID, 20))
	im.SegmentIndexes.Insert(4, genSegIndex(4, meta.IndexID, 20))
	im.SegmentIndexes.Insert(5, genSegIndex(5, meta.IndexID, 20))
	im.SegmentIndexes.Insert(6, genSegIndex(6, meta.IndexID, 20))
	im.SegmentIndexes.Insert(7, genSegIndex(7, meta.IndexID, 20))
	tests := []struct {
		name      string
		fields    fields
		args      args
		wantErr   bool
		wantPlans []*datapb.CompactionPlan
	}{
		{
			"test small segment",
			fields{
				&meta.Meta{
					// 7 segments with 200MB each. The first 5 clear the
					// full-tier fill-rate gate and are packed into one
					// bucket; the remaining 2 stay below
					// MaxFragmentsPerGroup and are left uncompacted.
					Segments:     mockSegmentsInfo(200, 200, 200, 200, 200, 200, 200),
					IndexCatalog: im,
					MetaStore:    metaStore,
				},
				mock0Allocator,
				make(chan *CompactionSignal, 1),
				&spyCompactionInspector{t: t, spyChan: make(chan *datapb.CompactionPlan, 1)},
				nil,
			},
			args{
				2,
				&view.CompactTime{},
			},
			false,
			nil,
		},
	}
	for _, tt := range tests {
		(tt.fields.inspector).(*spyCompactionInspector).meta = tt.fields.meta
		t.Run(tt.name, func(t *testing.T) {
			tt.fields.meta.MetaStore.LoadChannelCheckpoints(map[string]*msgpb.MsgPosition{
				"ch1": {
					Timestamp: tsoutil.ComposeTSByTime(time.Now()),
					MsgID:     []byte{1, 2, 3, 4},
				},
			})
			tr := &compactionTrigger{
				meta:                      tt.fields.meta,
				indexMeta:                 im,
				handler:                   meta.NewMockHandlerWithMeta(tt.fields.meta),
				allocator:                 tt.fields.allocator,
				Signals:                   make(chan *CompactionSignal, 100),
				inspector:                 tt.fields.inspector,
				globalTrigger:             tt.fields.globalTrigger,
				indexEngineVersionManager: index.NewTestVersionManager(),
				closeCh:                   lifetime.NewSafeChan(),
				testingOnly:               true,
			}
			tr.Start()
			defer tr.Stop()
			_, err := tr.TriggerCompaction(context.TODO(), NewCompactionSignal())
			assert.Equal(t, tt.wantErr, err != nil)
			spy := (tt.fields.inspector).(*spyCompactionInspector)
			select {
			case val := <-spy.spyChan:
				// 5 of the 7 segments clear the full-tier fill-rate gate
				// and are packed into a single bucket; the remaining 2
				// stay below MaxFragmentsPerGroup and are left uncompacted.
				assert.Equal(t, 5, len(val.SegmentBinlogs))
				return
			case <-time.After(3 * time.Second):
				assert.Fail(t, "failed to get plan")
				return
			}
		})
	}
}

// Test segment compaction target size
func Test_compactionTrigger_noplan_random_size(t *testing.T) {
	Params.Save(Params.DataCoordCfg.TwoTierCompaction.Key, "true")
	defer Params.Save(Params.DataCoordCfg.TwoTierCompaction.Key, "false")

	type fields struct {
		meta          *meta.Meta
		allocator     allocator.Allocator
		signals       chan *CompactionSignal
		inspector     CompactionInspector
		globalTrigger *time.Ticker
	}
	type args struct {
		collectionID int64
		compactTime  *view.CompactTime
	}

	segmentInfos := meta.NewSegmentsInfo(metacache.NewMetaStore(nil))

	size := []int64{
		510, 500, 480, 300, 250, 200, 128, 128, 128, 127,
		40, 40, 40, 40, 40, 40, 40, 40, 40, 40,
		20, 20, 20, 20, 20, 20, 20, 20, 20, 20,
		10, 10, 10, 10, 10, 10, 10, 10, 10, 10,
		10, 10, 10, 10, 10, 10, 10, 10, 10, 10,
	}

	vecFieldID := int64(201)

	indexMeta := index.NewSegmentIndexMeta(nil)
	indexMeta.Indexes = map[UniqueID]map[UniqueID]*model.Index{
		2: {
			meta.IndexID: {
				TenantID:     "",
				CollectionID: 2,
				FieldID:      vecFieldID,
				IndexID:      meta.IndexID,
				IndexName:    "_default_idx",
				IsDeleted:    false,
				CreateTime:   0,
				TypeParams:   nil,
				IndexParams: []*commonpb.KeyValuePair{
					{
						Key:   common.IndexTypeKey,
						Value: "HNSW",
					},
				},
				IsAutoIndex:     false,
				UserIndexParams: nil,
			},
		},
	}

	for i := UniqueID(0); i < 50; i++ {
		info := &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:             i,
				CollectionID:   2,
				PartitionID:    1,
				LastExpireTime: 100,
				NumOfRows:      size[i],
				MaxRowNum:      512,
				InsertChannel:  "ch1",
				State:          commonpb.SegmentState_Flushed,
				Binlogs: []*datapb.FieldBinlog{
					{
						Binlogs: []*datapb.Binlog{
							{EntriesNum: 5, LogPath: "log1", LogSize: size[i] * 2 * 1024 * 1024, MemorySize: size[i] * 2 * 1024 * 1024},
						},
					},
				},
				IsSorted: true,
			},
			LastFlushTime: time.Now(),
		}

		indexMeta.UpdateSegmentIndex(&model.SegmentIndex{
			SegmentID:    i,
			CollectionID: 2,
			PartitionID:  1,
			NumRows:      100,
			IndexID:      meta.IndexID,
			BuildID:      i,
			NodeID:       0,
			IndexVersion: 1,
			IndexState:   commonpb.IndexState_Finished,
		})

		segmentInfos.SetSegment(i, info)
	}

	mock0Allocator := meta.NewMockAllocator(t)

	metaStore := metacache.NewMetaStore(nil)
	metaStore.PutCollection(&meta.CollectionInfo{
		ID: 2,
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{
					FieldID:  vecFieldID,
					DataType: schemapb.DataType_FloatVector,
					TypeParams: []*commonpb.KeyValuePair{
						{
							Key:   common.DimKey,
							Value: "128",
						},
					},
				},
			},
		},
	})

	tests := []struct {
		name      string
		fields    fields
		args      args
		wantErr   bool
		wantPlans []*datapb.CompactionPlan
	}{
		{
			"test rand size segment",
			fields{
				&meta.Meta{
					Segments:     segmentInfos,
					MetaStore:    metaStore,
					IndexCatalog: indexMeta,
				},
				mock0Allocator,
				make(chan *CompactionSignal, 1),
				&spyCompactionInspector{t: t, spyChan: make(chan *datapb.CompactionPlan, 10)},
				nil,
			},
			args{
				2,
				&view.CompactTime{},
			},
			false,
			nil,
		},
	}
	for _, tt := range tests {
		(tt.fields.inspector).(*spyCompactionInspector).meta = tt.fields.meta
		t.Run(tt.name, func(t *testing.T) {
			tt.fields.meta.MetaStore.LoadChannelCheckpoints(map[string]*msgpb.MsgPosition{
				"ch1": {
					Timestamp: tsoutil.ComposeTSByTime(time.Now()),
					MsgID:     []byte{1, 2, 3, 4},
				},
			})
			tr := &compactionTrigger{
				meta:                      tt.fields.meta,
				indexMeta:                 indexMeta,
				handler:                   meta.NewMockHandlerWithMeta(tt.fields.meta),
				allocator:                 tt.fields.allocator,
				Signals:                   make(chan *CompactionSignal, 100),
				inspector:                 tt.fields.inspector,
				globalTrigger:             tt.fields.globalTrigger,
				indexEngineVersionManager: index.NewTestVersionManager(),
				closeCh:                   lifetime.NewSafeChan(),
				testingOnly:               true,
			}
			tr.Start()
			defer tr.Stop()
			_, err := tr.TriggerCompaction(context.TODO(), NewCompactionSignal())
			assert.Equal(t, tt.wantErr, err != nil)
			spy := (tt.fields.inspector).(*spyCompactionInspector)

			// should be split into two plans
			var plans []*datapb.CompactionPlan
			ticker := time.NewTicker(3 * time.Second)
			defer ticker.Stop()
		WAIT:
			for {
				select {
				case val := <-spy.spyChan:
					plans = append(plans, val)
				case <-ticker.C:
					break WAIT
				}
			}

			// Two-tier algorithm with expectedSize=1GiB (HNSW index):
			// 3 segments (510,500,480 MB residual) are full → excluded
			// Full-tier: {300,200} and {250,128,128} clear fill-rate gate
			// Fragment-tier: 40 fragments (10×40MB, 10×20MB, 20×10MB)
			//   exceed maxFragments=8, packed toward middleSize=256MB
			assert.GreaterOrEqual(t, len(plans), 2, "at least 2 full-tier plans")
		})
	}
}

// Test shouldDoSingleCompaction
func Test_compactionTrigger_shouldDoSingleCompaction(t *testing.T) {
	indexMeta := index.NewSegmentIndexMeta(nil)
	mock0Allocator := meta.NewMockAllocator(t)
	trigger := NewCompactionTrigger(&meta.Meta{
		IndexCatalog: indexMeta,
	}, indexMeta, &Inspector{}, mock0Allocator, meta.NewMockHandler(), index.NewIndexEngineVersionManager())

	// Test too many deltalogs.
	var binlogs []*datapb.FieldBinlog
	for i := UniqueID(0); i < 1000; i++ {
		binlogs = append(binlogs, &datapb.FieldBinlog{
			Binlogs: []*datapb.Binlog{
				{EntriesNum: 5, LogPath: "log1", LogSize: 100, MemorySize: 100},
			},
		})
	}
	info := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             1,
			CollectionID:   2,
			PartitionID:    1,
			LastExpireTime: 100,
			NumOfRows:      100,
			MaxRowNum:      300,
			InsertChannel:  "ch1",
			State:          commonpb.SegmentState_Flushed,
			Deltalogs:      binlogs,
		},
	}

	couldDo := trigger.ShouldDoSingleCompaction(info, &view.CompactTime{})
	assert.True(t, couldDo)

	// Test too many stats log
	info = &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             1,
			CollectionID:   2,
			PartitionID:    1,
			LastExpireTime: 100,
			NumOfRows:      100,
			MaxRowNum:      300,
			InsertChannel:  "ch1",
			State:          commonpb.SegmentState_Flushed,
			Statslogs:      binlogs,
		},
	}

	couldDo = trigger.ShouldDoSingleCompaction(info, &view.CompactTime{})
	assert.False(t, couldDo)

	// Test expire triggered  compaction
	var binlogs2 []*datapb.FieldBinlog
	for i := UniqueID(0); i < 100; i++ {
		binlogs2 = append(binlogs2, &datapb.FieldBinlog{
			Binlogs: []*datapb.Binlog{
				{EntriesNum: 5, LogPath: "log1", LogSize: 100000, TimestampFrom: 300, TimestampTo: 500, MemorySize: 100000},
			},
		})
	}

	for i := UniqueID(0); i < 100; i++ {
		binlogs2 = append(binlogs2, &datapb.FieldBinlog{
			Binlogs: []*datapb.Binlog{
				{EntriesNum: 5, LogPath: "log1", LogSize: 1000000, TimestampFrom: 300, TimestampTo: 1000, MemorySize: 1000000},
			},
		})
	}
	info2 := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             1,
			CollectionID:   2,
			PartitionID:    1,
			LastExpireTime: 600,
			NumOfRows:      10000,
			MaxRowNum:      300,
			InsertChannel:  "ch1",
			State:          commonpb.SegmentState_Flushed,
			Binlogs:        binlogs2,
		},
	}

	// expire time < Timestamp To
	couldDo = trigger.ShouldDoSingleCompaction(info2, &view.CompactTime{ExpireTime: 300})
	assert.False(t, couldDo)

	// Opportunistic quantile-based ratio/size check has 20% bucket
	// granularity (vs. the legacy per-binlog computation). At
	// expireTime=600 all five quantiles are 500 < 600, so qualifyingIdx=4;
	// the under-estimate rule drops one bucket → expiredFraction = 0.8.
	// approxExpiredSize = 0.8 × InsertBinlogSize comfortably exceeds the
	// 10 MiB threshold and compaction triggers. (Legacy precise per-
	// binlog sum would have been 100 × 100 KiB = 10 MiB, exactly at
	// threshold; the approximate path now sits above it.)
	couldDo = trigger.ShouldDoSingleCompaction(info2, &view.CompactTime{ExpireTime: 600})
	assert.True(t, couldDo)

	// expire time < Timestamp False
	couldDo = trigger.ShouldDoSingleCompaction(info2, &view.CompactTime{ExpireTime: 1200})
	assert.True(t, couldDo)

	// Test Delete triggered compaction
	var binlogs3 []*datapb.FieldBinlog
	for i := UniqueID(0); i < 100; i++ {
		binlogs3 = append(binlogs2, &datapb.FieldBinlog{
			Binlogs: []*datapb.Binlog{
				{EntriesNum: 5, LogPath: "log1", LogSize: 100000, TimestampFrom: 300, TimestampTo: 500, MemorySize: 100000},
			},
		})
	}

	info3 := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             1,
			CollectionID:   2,
			PartitionID:    1,
			LastExpireTime: 700,
			NumOfRows:      100,
			MaxRowNum:      300,
			InsertChannel:  "ch1",
			State:          commonpb.SegmentState_Flushed,
			Binlogs:        binlogs3,
			Deltalogs: []*datapb.FieldBinlog{
				{
					Binlogs: []*datapb.Binlog{
						{EntriesNum: 200, LogPath: "deltalog1"},
					},
				},
			},
		},
	}

	// deltalog is large enough, should do compaction
	couldDo = trigger.ShouldDoSingleCompaction(info3, &view.CompactTime{})
	assert.True(t, couldDo)

	mockVersionManager := index.NewMockVersionManager(t)
	mockVersionManager.On("ResolveVecIndexVersion").Return(int32(2)).Maybe()
	trigger.indexEngineVersionManager = mockVersionManager
	info4 := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             1,
			CollectionID:   2,
			PartitionID:    1,
			LastExpireTime: 600,
			NumOfRows:      10000,
			MaxRowNum:      300,
			InsertChannel:  "ch1",
			State:          commonpb.SegmentState_Flushed,
			Binlogs:        binlogs2,
		},
	}

	info5 := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             1,
			CollectionID:   2,
			PartitionID:    1,
			LastExpireTime: 600,
			NumOfRows:      10000,
			MaxRowNum:      300,
			InsertChannel:  "ch1",
			State:          commonpb.SegmentState_Flushed,
			Binlogs:        binlogs2,
		},
	}

	info6 := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             1,
			CollectionID:   2,
			PartitionID:    1,
			LastExpireTime: 600,
			NumOfRows:      10000,
			MaxRowNum:      300,
			InsertChannel:  "ch1",
			State:          commonpb.SegmentState_Flushed,
			Binlogs:        binlogs2,
		},
	}

	indexMeta.UpdateSegmentIndex(&model.SegmentIndex{
		SegmentID:           1,
		IndexID:             101,
		CurrentIndexVersion: 1,
		IndexFileKeys:       []string{"index1"},
	})

	indexMeta.Indexes = map[UniqueID]map[UniqueID]*model.Index{
		2: {
			101: {
				CollectionID: 2,
				IndexID:      101,
				IndexParams: []*commonpb.KeyValuePair{
					{Key: common.IndexTypeKey, Value: "HNSW"},
				},
			},
		},
	}

	// expire time < Timestamp To, but index engine version is 2 which is larger than CurrentIndexVersion in segmentIndex
	Params.Save(Params.DataCoordCfg.AutoUpgradeSegmentIndex.Key, "true")
	defer Params.Save(Params.DataCoordCfg.AutoUpgradeSegmentIndex.Key, "false")
	couldDo = trigger.ShouldDoSingleCompaction(info4, &view.CompactTime{ExpireTime: 300})
	assert.True(t, couldDo)

	indexMeta.UpdateSegmentIndex(&model.SegmentIndex{
		SegmentID:           1,
		IndexID:             101,
		CurrentIndexVersion: 2,
		IndexFileKeys:       []string{"index1"},
	})
	// expire time < Timestamp To, and index engine version is 2 which is equal CurrentIndexVersion in segmentIndex
	couldDo = trigger.ShouldDoSingleCompaction(info5, &view.CompactTime{ExpireTime: 300})
	assert.False(t, couldDo)

	Params.Save(Params.DataCoordCfg.ForceRebuildSegmentIndex.Key, "true")
	defer Params.Save(Params.DataCoordCfg.ForceRebuildSegmentIndex.Key, "false")
	Params.Save(Params.DataCoordCfg.TargetVecIndexVersion.Key, "5")
	defer Params.Save(Params.DataCoordCfg.TargetVecIndexVersion.Key, "-1")
	forceRebuildVersionManager := index.NewMockVersionManager(t)
	forceRebuildVersionManager.On("ResolveVecIndexVersion").Return(int32(5)).Maybe()
	trigger.indexEngineVersionManager = forceRebuildVersionManager
	couldDo = trigger.ShouldDoSingleCompaction(info5, &view.CompactTime{ExpireTime: 300})
	assert.True(t, couldDo)

	indexMeta.UpdateSegmentIndex(&model.SegmentIndex{
		SegmentID:           1,
		IndexID:             101,
		CurrentIndexVersion: 1,
		IndexFileKeys:       nil,
	})
	// expire time < Timestamp To, and index engine version is 2 which is larger than CurrentIndexVersion in segmentIndex but indexFileKeys is nil
	couldDo = trigger.ShouldDoSingleCompaction(info6, &view.CompactTime{ExpireTime: 300})
	assert.False(t, couldDo)

	// Test import segment: old row timestamps should not trigger TTL compaction when commit_timestamp is recent
	t.Run("import segment not TTL-triggered by old row timestamps", func(t *testing.T) {
		// Row timestamps are very old (ts=1000), but commit_timestamp is in the future (now + 1 day).
		// expireTime is 5000 which is > row timestamps but < commit_timestamp.
		// Without the fix, rows appear expired. With the fix, commit_timestamp is used as effective ts.
		now := time.Now()
		commitTs := tsoutil.ComposeTSByTime(now.Add(24 * time.Hour)) // future: definitely not expired
		expireTime := uint64(5000)                                   // > old row ts (1000) but < commitTs

		var importBinlogs []*datapb.FieldBinlog
		for i := 0; i < 100; i++ {
			importBinlogs = append(importBinlogs, &datapb.FieldBinlog{
				Binlogs: []*datapb.Binlog{
					// TimestampTo=1000: very old, looks expired compared to expireTime=5000
					{EntriesNum: 5, LogPath: "log1", LogSize: 100000, TimestampFrom: 500, TimestampTo: 1000, MemorySize: 100000},
				},
			})
		}

		importSegment := &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:              1,
				CollectionID:    2,
				PartitionID:     1,
				LastExpireTime:  2000,
				NumOfRows:       500,
				MaxRowNum:       1000,
				InsertChannel:   "ch1",
				State:           commonpb.SegmentState_Flushed,
				Binlogs:         importBinlogs,
				CommitTimestamp: commitTs,
			},
		}

		// Without commit_timestamp fix, all rows look expired (TimestampTo=1000 < expireTime=5000),
		// and 100% expired ratio would trigger compaction. With the fix, commit_timestamp is used
		// as the effective ts, which is far in the future, so no TTL compaction is triggered.
		couldDo := trigger.ShouldDoSingleCompaction(importSegment, &view.CompactTime{ExpireTime: expireTime})
		assert.False(t, couldDo, "import segment with recent commit_timestamp should not be TTL-compacted due to old row timestamps")
	})
}

func Test_compactionTrigger_shouldDoSingleCompaction_CommitTimestamp(t *testing.T) {
	indexMeta := index.NewSegmentIndexMeta(nil)
	mock0Allocator := meta.NewMockAllocator(t)
	trigger := NewCompactionTrigger(&meta.Meta{
		IndexCatalog: indexMeta,
	}, indexMeta, &Inspector{}, mock0Allocator, meta.NewMockHandler(), index.NewIndexEngineVersionManager())

	// Import segment: binlog TimestampFrom=100, TimestampTo=500 (very old)
	// commit_timestamp=2000 (current time)
	// expireTime=1000 — between old binlog ts and commit_ts
	// Without fix: would trigger (500 < 1000). With fix: must NOT trigger (max(500,2000)=2000 > 1000).
	importSeg := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:              99,
			CollectionID:    1,
			NumOfRows:       1000,
			State:           commonpb.SegmentState_Flushed,
			CommitTimestamp: 2000,
			Binlogs: []*datapb.FieldBinlog{
				{Binlogs: []*datapb.Binlog{
					{EntriesNum: 900, TimestampFrom: 100, TimestampTo: 500, MemorySize: 1024 * 1024},
				}},
			},
		},
	}
	// expireTime=1000: old binlog ts (500) < 1000, but commit_ts (2000) > 1000 → NOT expired
	shouldCompact := trigger.ShouldDoSingleCompaction(importSeg, &view.CompactTime{ExpireTime: 1000})
	assert.False(t, shouldCompact,
		"import segment with commit_ts=2000 must NOT be TTL-compacted at expireTime=1000")

	// At expireTime=3000 > commit_ts=2000 → should compact
	shouldCompact = trigger.ShouldDoSingleCompaction(importSeg, &view.CompactTime{ExpireTime: 3000})
	assert.True(t, shouldCompact,
		"import segment with commit_ts=2000 MUST be TTL-compacted at expireTime=3000")

	// Normal segment (commit_ts=0): old behavior preserved
	normalSeg := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:        100,
			NumOfRows: 1000,
			State:     commonpb.SegmentState_Flushed,
			// CommitTimestamp = 0
			Binlogs: []*datapb.FieldBinlog{
				{Binlogs: []*datapb.Binlog{
					{EntriesNum: 900, TimestampFrom: 100, TimestampTo: 500, MemorySize: 1024 * 1024},
				}},
			},
		},
	}
	// Normal: 500 < 1000 → should compact (old behavior unchanged)
	shouldCompact = trigger.ShouldDoSingleCompaction(normalSeg, &view.CompactTime{ExpireTime: 1000})
	assert.True(t, shouldCompact,
		"normal segment with binlog ts=500 MUST be TTL-compacted at expireTime=1000 (unchanged behavior)")
}

func Test_compactionTrigger_ShouldStrictCompactExpiry(t *testing.T) {
	trigger := &compactionTrigger{}

	now := time.Now()
	expireTS := tsoutil.ComposeTSByTime(now)
	compact := &view.CompactTime{
		ExpireTime: expireTS,
	}

	segment := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:            10,
			CollectionID:  20,
			PartitionID:   30,
			InsertChannel: "test-channel",
		},
	}

	t.Run("no tolerance, fromTs before expire time => should compact", func(t *testing.T) {
		Params.Save(Params.DataCoordCfg.CompactionExpiryTolerance.Key, "0")
		defer Params.Save(Params.DataCoordCfg.CompactionExpiryTolerance.Key, "-1") // reset
		fromTs := tsoutil.ComposeTSByTime(now.Add(-time.Hour))
		shouldCompact := trigger.ShouldCompactExpiry(fromTs, compact, segment)
		assert.True(t, shouldCompact)
	})

	t.Run("negative tolerance, disable force expiry compaction => should not compact", func(t *testing.T) {
		fromTs := tsoutil.ComposeTSByTime(now.Add(-time.Hour))
		shouldCompact := trigger.ShouldCompactExpiry(fromTs, compact, segment)
		assert.False(t, shouldCompact)
	})

	t.Run("with tolerance, fromTs within tolerance => should NOT compact", func(t *testing.T) {
		Params.Save(Params.DataCoordCfg.CompactionExpiryTolerance.Key, "2")
		defer Params.Save(Params.DataCoordCfg.CompactionExpiryTolerance.Key, "-1") // reset

		fromTs := tsoutil.ComposeTSByTime(now.Add(-time.Hour)) // within 2h tolerance
		shouldCompact := trigger.ShouldCompactExpiry(fromTs, compact, segment)
		assert.False(t, shouldCompact)
	})

	t.Run("with tolerance, fromTs before expireTime - tolerance => should compact", func(t *testing.T) {
		Params.Save(Params.DataCoordCfg.CompactionExpiryTolerance.Key, "2")
		defer Params.Save(Params.DataCoordCfg.CompactionExpiryTolerance.Key, "-1") // reset
		fromTs := tsoutil.ComposeTSByTime(now.Add(-3 * time.Hour))                 // earlier than expireTime - 30m
		shouldCompact := trigger.ShouldCompactExpiry(fromTs, compact, segment)
		assert.True(t, shouldCompact)
	})
}

func Test_compactionTrigger_new(t *testing.T) {
	type args struct {
		meta      *meta.Meta
		inspector CompactionInspector
		allocator allocator.Allocator
	}
	tests := []struct {
		name string
		args args
	}{
		{
			"test new trigger",
			args{
				&meta.Meta{},
				&Inspector{},
				allocator.NewMockAllocator(t),
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := NewCompactionTrigger(tt.args.meta, nil, tt.args.inspector, tt.args.allocator, meta.NewMockHandler(), index.NewTestVersionManager())
			assert.Equal(t, tt.args.meta, got.meta)
			assert.Equal(t, tt.args.inspector, got.inspector)
			assert.Equal(t, tt.args.allocator, got.allocator)
		})
	}
}

func TestCompactionTriggerKeepsMixedSchemaVersionSegments(t *testing.T) {
	paramtable.Init()

	collectionID := int64(1)
	partitionID := int64(10)
	channel := "ch-1"
	schema := meta.NewTestSchema()
	schema.Version = 5
	store := metacache.NewMetaStore(nil)
	im := index.NewSegmentIndexMeta(nil)
	mt := &meta.Meta{
		Segments:  meta.NewSegmentsInfo(store),
		MetaStore: store,
	}
	mt.IndexCatalog = im
	mt.AddCollection(&meta.CollectionInfo{ID: collectionID, Schema: schema})

	for _, item := range []struct {
		id            int64
		schemaVersion int32
	}{
		{id: 101, schemaVersion: 3},
		{id: 102, schemaVersion: 5},
		{id: 103, schemaVersion: 4},
	} {
		mt.Segments.SetSegment(item.id, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID:            item.id,
			CollectionID:  collectionID,
			PartitionID:   partitionID,
			InsertChannel: channel,
			State:         commonpb.SegmentState_Flushed,
			Level:         datapb.SegmentLevel_L1,
			IsSorted:      true,
			NumOfRows:     10,
			MaxRowNum:     100,
			SchemaVersion: item.schemaVersion,
			Binlogs:       []*datapb.FieldBinlog{{FieldID: 1, Binlogs: []*datapb.Binlog{{EntriesNum: 10, MemorySize: 1}}}},
		}})
	}

	inspector := &spyCompactionInspector{t: t, spyChan: make(chan *datapb.CompactionPlan, 1), meta: mt}
	trigger := NewCompactionTrigger(mt, im, inspector, newMock0Allocator(t), meta.NewMockHandlerWithMeta(mt), index.NewTestVersionManager())
	err := trigger.handleSignal(&CompactionSignal{
		id:           1,
		CollectionID: collectionID,
		partitionID:  partitionID,
		channel:      channel,
		IsForce:      true,
	})
	assert.NoError(t, err)

	select {
	case plan := <-inspector.spyChan:
		var got []int64
		for _, segment := range plan.GetSegmentBinlogs() {
			got = append(got, segment.GetSegmentID())
		}
		assert.ElementsMatch(t, []int64{101, 102, 103}, got)
	case <-time.After(time.Second):
		assert.Fail(t, "expected compaction plan for mixed schema version segments")
	}
}

func Test_compactionTrigger_getCompactTime(t *testing.T) {
	coll := &meta.CollectionInfo{
		ID:         1,
		Schema:     meta.NewTestSchema(),
		Partitions: []UniqueID{1},
		Properties: []*commonpb.KeyValuePair{
			{Key: common.CollectionTTLConfigKey, Value: "10"},
		},
	}
	now := tsoutil.ComposeTSByTime(time.Now())
	ct, err := getCompactTime(now, coll)
	assert.NoError(t, err)
	assert.NotNil(t, ct)
}

type CompactionTriggerSuite struct {
	suite.Suite

	collectionID int64
	partitionID  int64
	channel      string

	indexID    int64
	vecFieldID int64

	meta           *meta.Meta
	tr             *compactionTrigger
	allocator      *allocator.MockAllocator
	handler        *meta.NMockHandler
	inspector      *MockCompactionInspector
	versionManager *index.MockVersionManager
}

func (s *CompactionTriggerSuite) SetupSuite() {
	paramtable.Init()
}

func (s *CompactionTriggerSuite) genSeg(segID, numRows int64) *datapb.SegmentInfo {
	return &datapb.SegmentInfo{
		ID:             segID,
		CollectionID:   s.collectionID,
		PartitionID:    s.partitionID,
		LastExpireTime: 100,
		NumOfRows:      numRows,
		MaxRowNum:      110,
		InsertChannel:  s.channel,
		State:          commonpb.SegmentState_Flushed,
		Binlogs: []*datapb.FieldBinlog{
			{
				Binlogs: []*datapb.Binlog{
					{EntriesNum: 5, LogPath: "log1", LogSize: 100, MemorySize: 100},
				},
			},
		},
		IsSorted: true,
	}
}

func (s *CompactionTriggerSuite) genSegIndex(segID, indexID UniqueID, numRows int64) *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex] {
	segIdx := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
	segIdx.Insert(indexID, &model.SegmentIndex{
		SegmentID:    segID,
		CollectionID: s.collectionID,
		PartitionID:  s.partitionID,
		NumRows:      numRows,
		IndexID:      indexID,
		BuildID:      segID,
		NodeID:       0,
		IndexVersion: 1,
		IndexState:   commonpb.IndexState_Finished,
	})
	return segIdx
}

func (s *CompactionTriggerSuite) SetupTest() {
	s.collectionID = 100
	s.partitionID = 200
	s.indexID = 300
	s.vecFieldID = 400
	s.channel = "dml_0_100v0"
	catalog := mocks.NewDataCoordCatalog(s.T())
	catalog.EXPECT().SaveChannelCheckpoint(mock.Anything, s.channel, mock.Anything).Return(nil)

	seg1 := &meta.SegmentInfo{
		SegmentInfo:   s.genSeg(1, 60),
		LastFlushTime: time.Now().Add(-100 * time.Minute),
	}
	seg2 := &meta.SegmentInfo{
		SegmentInfo:   s.genSeg(2, 60),
		LastFlushTime: time.Now(),
	}
	seg3 := &meta.SegmentInfo{
		SegmentInfo:   s.genSeg(3, 60),
		LastFlushTime: time.Now(),
	}
	seg4 := &meta.SegmentInfo{
		SegmentInfo:   s.genSeg(4, 60),
		LastFlushTime: time.Now(),
	}
	seg5 := &meta.SegmentInfo{
		SegmentInfo:   s.genSeg(5, 60),
		LastFlushTime: time.Now(),
	}
	seg6 := &meta.SegmentInfo{
		SegmentInfo:   s.genSeg(6, 60),
		LastFlushTime: time.Now(),
	}

	metaStore := metacache.NewMetaStore(catalog)
	metaStore.PutCollection(&meta.CollectionInfo{
		ID: s.collectionID,
		Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{
					FieldID:  s.vecFieldID,
					DataType: schemapb.DataType_FloatVector,
				},
			},
		},
	})

	im := &index.IndexMeta{
		SegmentIndexes: typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
		Indexes: map[UniqueID]map[UniqueID]*model.Index{
			s.collectionID: {
				s.indexID: {
					TenantID:     "",
					CollectionID: s.collectionID,
					FieldID:      s.vecFieldID,
					IndexID:      s.indexID,
					IndexName:    "_default_idx",
					IsDeleted:    false,
					CreateTime:   0,
					TypeParams:   nil,
					IndexParams: []*commonpb.KeyValuePair{
						{
							Key:   common.IndexTypeKey,
							Value: "HNSW",
						},
					},
					IsAutoIndex:     false,
					UserIndexParams: nil,
				},
			},
		},
	}
	im.SegmentIndexes.Insert(1, s.genSegIndex(1, meta.IndexID, 60))
	im.SegmentIndexes.Insert(2, s.genSegIndex(2, meta.IndexID, 60))
	im.SegmentIndexes.Insert(3, s.genSegIndex(3, meta.IndexID, 60))
	im.SegmentIndexes.Insert(4, s.genSegIndex(4, meta.IndexID, 60))
	im.SegmentIndexes.Insert(5, s.genSegIndex(5, meta.IndexID, 60))
	im.SegmentIndexes.Insert(6, s.genSegIndex(6, meta.IndexID, 60))
	s.meta = &meta.Meta{
		ChannelSync: meta.NewChannelSync(),
		Catalog:     catalog,
		Segments: meta.NewSegmentsInfoWithSegments(map[int64]*meta.SegmentInfo{
			1: seg1,
			2: seg2,
			3: seg3,
			4: seg4,
			5: seg5,
			6: seg6,
		}),
		IndexCatalog: im,
		MetaStore:    metaStore,
	}
	s.meta.UpdateChannelCheckpoint(context.TODO(), s.channel, &msgpb.MsgPosition{
		ChannelName: s.channel,
		Timestamp:   tsoutil.ComposeTSByTime(time.Now()),
		MsgID:       []byte{1, 2, 3, 4},
	})
	s.allocator = allocator.NewMockAllocator(s.T())
	s.inspector = NewMockCompactionInspector(s.T())
	s.handler = meta.NewNMockHandler(s.T())
	s.versionManager = index.NewMockVersionManager(s.T())
	// Subtests rebuild the fixture, so stop the trigger being replaced: a
	// deferred retry it armed would otherwise fire on mocks whose test is over.
	if s.tr != nil {
		s.tr.Stop()
	}
	s.tr = NewCompactionTrigger(
		s.meta,
		im,
		s.inspector,
		s.allocator,
		s.handler,
		s.versionManager,
	)
	s.tr.testingOnly = true
}

func (s *CompactionTriggerSuite) TearDownTest() {
	s.tr.Stop()
}

func (s *CompactionTriggerSuite) TestHandleSignal() {
	s.Run("getCompaction_failed", func() {
		defer s.SetupTest()
		tr := s.tr
		s.inspector.EXPECT().isFull().Return(false)
		s.inspector.EXPECT().getRemainingCapacity().Return(-1).Maybe()
		// s.allocator.EXPECT().AllocTimestamp(mock.Anything).Return(10000, nil)
		s.handler.EXPECT().GetCollection(mock.Anything, int64(100)).Return(nil, errors.New("mocked"))
		tr.handleSignal(&CompactionSignal{
			CollectionID: s.collectionID,
			partitionID:  s.partitionID,
			channel:      s.channel,
			IsForce:      false,
		})

		// suite shall check inspector.enqueueCompaction never called
	})

	s.Run("collectionAutoCompactionConfigError", func() {
		defer s.SetupTest()
		tr := s.tr
		s.inspector.EXPECT().isFull().Return(false)
		s.inspector.EXPECT().getRemainingCapacity().Return(-1).Maybe()
		// s.allocator.EXPECT().AllocTimestamp(mock.Anything).Return(10000, nil)
		s.handler.EXPECT().GetCollection(mock.Anything, int64(100)).Return(&meta.CollectionInfo{
			Properties: []*commonpb.KeyValuePair{
				{Key: common.CollectionAutoCompactionKey, Value: "bad_value"},
			},
			Schema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{
						FieldID:  s.vecFieldID,
						DataType: schemapb.DataType_FloatVector,
					},
				},
			},
		}, nil)
		tr.handleSignal(&CompactionSignal{
			CollectionID: s.collectionID,
			partitionID:  s.partitionID,
			channel:      s.channel,
			IsForce:      false,
		})

		// suite shall check inspector.enqueueCompaction never called
	})

	s.Run("collectionAutoCompactionDisabled", func() {
		defer s.SetupTest()
		tr := s.tr
		s.inspector.EXPECT().isFull().Return(false)
		s.inspector.EXPECT().getRemainingCapacity().Return(-1).Maybe()
		// s.allocator.EXPECT().AllocTimestamp(mock.Anything).Return(10000, nil)
		s.handler.EXPECT().GetCollection(mock.Anything, int64(100)).Return(&meta.CollectionInfo{
			Properties: []*commonpb.KeyValuePair{
				{Key: common.CollectionAutoCompactionKey, Value: "false"},
			},
			ID: s.collectionID,
			Schema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{
						FieldID:  s.vecFieldID,
						DataType: schemapb.DataType_FloatVector,
					},
				},
			},
		}, nil)
		tr.handleSignal(&CompactionSignal{
			CollectionID: s.collectionID,
			partitionID:  s.partitionID,
			channel:      s.channel,
			IsForce:      false,
		})

		// suite shall check inspector.enqueueCompaction never called
	})

	s.Run("collectionAutoCompactionDisabled_force", func() {
		defer s.SetupTest()
		tr := s.tr
		s.inspector.EXPECT().isFull().Return(false)
		s.inspector.EXPECT().getRemainingCapacity().Return(-1).Maybe()
		// s.allocator.EXPECT().AllocTimestamp(mock.Anything).Return(10000, nil)
		// s.allocator.EXPECT().AllocID(mock.Anything).Return(20000, nil)
		start := int64(20000)
		s.allocator.EXPECT().AllocN(mock.Anything).RunAndReturn(func(i int64) (int64, int64, error) {
			return start, start + i, nil
		})
		s.allocator.EXPECT().AllocTimestamp(mock.Anything).Return(10000, nil)
		s.handler.EXPECT().GetCollection(mock.Anything, int64(100)).Return(&meta.CollectionInfo{
			Properties: []*commonpb.KeyValuePair{
				{Key: common.CollectionAutoCompactionKey, Value: "false"},
			},
			Schema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{
						FieldID:  s.vecFieldID,
						DataType: schemapb.DataType_FloatVector,
					},
				},
			},
		}, nil)
		s.inspector.EXPECT().EnqueueCompaction(mock.Anything).Return(nil)
		tr.handleSignal(&CompactionSignal{
			CollectionID: s.collectionID,
			partitionID:  s.partitionID,
			channel:      s.channel,
			IsForce:      true,
		})
	})

	s.Run("force compaction preallocates segment IDs from input size", func() {
		defer s.SetupTest()
		pt := paramtable.Get()
		pt.Save(pt.DataCoordCfg.IndexBasedCompaction.Key, "false")
		defer pt.Reset(pt.DataCoordCfg.IndexBasedCompaction.Key)
		pt.Save(pt.DataCoordCfg.CompactionPreAllocateIDExpansionFactor.Key, "1")
		defer pt.Reset(pt.DataCoordCfg.CompactionPreAllocateIDExpansionFactor.Key)
		pt.Save(pt.DataCoordCfg.SegmentMaxSize.Key, "100")
		defer pt.Reset(pt.DataCoordCfg.SegmentMaxSize.Key)

		const mb = 1024 * 1024
		s.meta.Segments.GetSegment(1).Binlogs[0].Binlogs[0].MemorySize = 250 * mb

		tr := s.tr
		handler := meta.NewNMockHandler(s.T())
		handler.EXPECT().GetCollection(mock.Anything, s.collectionID).
			Return(&meta.CollectionInfo{
				ID: s.collectionID,
				Schema: &schemapb.CollectionSchema{
					Fields: []*schemapb.FieldSchema{
						{FieldID: s.vecFieldID, DataType: schemapb.DataType_FloatVector},
					},
				},
			}, nil).Once()
		tr.handler = handler

		const (
			startID = int64(20000)
			planID  = int64(20003)
			endID   = int64(20004)
		)
		s.allocator.EXPECT().AllocN(int64(4)).Return(startID, endID, nil).Once()
		s.inspector.EXPECT().EnqueueCompaction(mock.MatchedBy(func(task *datapb.CompactionTask) bool {
			s.EqualValues(planID, task.GetPlanID())
			s.ElementsMatch([]int64{1}, task.GetInputSegments())
			s.EqualValues(startID, task.GetPreAllocatedSegmentIDs().GetBegin())
			s.EqualValues(planID, task.GetPreAllocatedSegmentIDs().GetEnd())
			return true
		})).Return(nil).Once()

		err := tr.handleSignal(NewCompactionSignal().
			WithCollectionID(s.collectionID).
			WithPartitionID(s.partitionID).
			WithChannel(s.channel).
			WithSegmentIDs(1).
			WithIsForce(true))
		s.NoError(err)
	})
}

func TestIsCollectionAutoCompactionEnabledExternal(t *testing.T) {
	coll := &meta.CollectionInfo{
		ID: 1,
		Schema: &schemapb.CollectionSchema{
			ExternalSource: "s3://external",
			Fields: []*schemapb.FieldSchema{
				{
					FieldID:       1,
					Name:          "external_pk",
					DataType:      schemapb.DataType_Int64,
					ExternalField: "pk_col",
				},
			},
		},
	}
	assert.False(t, policy.IsCollectionAutoCompactionEnabled(coll))
}

func (s *CompactionTriggerSuite) TestHandleGlobalSignal() {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{
				FieldID:  common.StartOfUserFieldID,
				DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{
						Key:   common.DimKey,
						Value: "128",
					},
				},
			},
			{
				FieldID:  common.StartOfUserFieldID + 1,
				DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{
						Key:   common.DimKey,
						Value: "128",
					},
				},
			},
		},
	}

	s.Run("GetCollection_failed", func() {
		defer s.SetupTest()
		tr := s.tr
		s.inspector.EXPECT().isFull().Return(false)
		s.inspector.EXPECT().getRemainingCapacity().Return(-1).Maybe()
		s.handler.EXPECT().GetCollection(mock.Anything, int64(100)).Return(nil, errors.New("mocked"))
		err := tr.handleSignal(NewCompactionSignal().
			WithCollectionID(s.collectionID).
			WithPartitionID(s.partitionID).
			WithChannel(s.channel))
		s.Error(err)
	})

	s.Run("collectionAutoCompactionConfigError", func() {
		defer s.SetupTest()
		tr := s.tr
		s.inspector.EXPECT().isFull().Return(false)
		s.inspector.EXPECT().getRemainingCapacity().Return(-1).Maybe()
		s.allocator.EXPECT().AllocTimestamp(mock.Anything).Return(10000, nil)
		s.handler.EXPECT().GetCollection(mock.Anything, int64(100)).Return(&meta.CollectionInfo{
			Schema: schema,
			Properties: []*commonpb.KeyValuePair{
				{Key: common.CollectionAutoCompactionKey, Value: "bad_value"},
			},
		}, nil)
		s.NotPanics(func() {
			err := tr.handleSignal(NewCompactionSignal().
				WithCollectionID(s.collectionID).
				WithPartitionID(s.partitionID).
				WithChannel(s.channel))
			s.NoError(err)
		}, "bad configuration shall not cause panicking")
	})

	s.Run("collectionAutoCompactionDisabled", func() {
		defer s.SetupTest()
		tr := s.tr
		s.inspector.EXPECT().isFull().Return(false)
		s.inspector.EXPECT().getRemainingCapacity().Return(-1).Maybe()
		s.handler.EXPECT().GetCollection(mock.Anything, int64(100)).Return(&meta.CollectionInfo{
			Schema: schema,
			Properties: []*commonpb.KeyValuePair{
				{Key: common.CollectionAutoCompactionKey, Value: "false"},
			},
		}, nil)
		err := tr.handleSignal(NewCompactionSignal().
			WithCollectionID(s.collectionID).
			WithPartitionID(s.partitionID).
			WithChannel(s.channel))
		s.NoError(err)
	})

	s.Run("collectionAutoCompactionDisabled_force", func() {
		defer s.SetupTest()
		tr := s.tr
		s.inspector.EXPECT().isFull().Return(false)
		s.inspector.EXPECT().getRemainingCapacity().Return(-1).Maybe()
		start := int64(20000)
		s.allocator.EXPECT().AllocN(mock.Anything).RunAndReturn(func(i int64) (int64, int64, error) {
			return start, start + i, nil
		}).Maybe()
		s.allocator.EXPECT().AllocTimestamp(mock.Anything).Return(10000, nil)
		s.handler.EXPECT().GetCollection(mock.Anything, int64(100)).Return(&meta.CollectionInfo{
			Schema: schema,
			Properties: []*commonpb.KeyValuePair{
				{Key: common.CollectionAutoCompactionKey, Value: "false"},
			},
		}, nil)
		err := tr.handleSignal(NewCompactionSignal().
			WithCollectionID(s.collectionID).
			WithPartitionID(s.partitionID).
			WithChannel(s.channel))
		s.NoError(err)
	})
}

// TestGlobalSignalContinuesPastSkippedCollection guards the collection-less
// signal sent by the periodic scheduler: a collection that opts out of auto
// compaction, an external collection, or a collection whose TTL property is
// invalid must only skip its own groups, never end the tick for the
// remaining collections.
func (s *CompactionTriggerSuite) TestGlobalSignalContinuesPastSkippedCollection() {
	const (
		enabledCollectionID = int64(101)
		enabledChannel      = "dml_0_101v0"
		enabledSegmentID    = int64(7)
		// Group order comes from map iteration, so a single tick only exposes
		// an early return when the skipped collection happens to be iterated
		// first. Repeating the tick makes the check deterministic in practice.
		ticks = 16
	)
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: s.vecFieldID, DataType: schemapb.DataType_FloatVector},
		},
	}

	// A second collection with one flushed, sorted segment. A lone segment is
	// below the minimum merge count, so evaluating it never produces a plan.
	addEnabledCollection := func() {
		seg := &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:             enabledSegmentID,
				CollectionID:   enabledCollectionID,
				PartitionID:    s.partitionID,
				LastExpireTime: 100,
				NumOfRows:      60,
				MaxRowNum:      110,
				InsertChannel:  enabledChannel,
				State:          commonpb.SegmentState_Flushed,
				Binlogs: []*datapb.FieldBinlog{
					{
						Binlogs: []*datapb.Binlog{
							{EntriesNum: 5, LogPath: "log7", LogSize: 100, MemorySize: 100},
						},
					},
				},
				IsSorted: true,
			},
			LastFlushTime: time.Now(),
		}
		s.meta.Segments.SetSegment(enabledSegmentID, seg)
		s.meta.AddCollection(&meta.CollectionInfo{ID: enabledCollectionID, Schema: schema})
	}

	run := func(skipped *meta.CollectionInfo) {
		// Rebuild the fixture inside the subtest so the mocks are bound to the
		// subtest's T and any unexpected call fails this subtest.
		s.SetupTest()
		pt := paramtable.Get()
		pt.Save(pt.DataCoordCfg.IndexBasedCompaction.Key, "false")
		defer pt.Reset(pt.DataCoordCfg.IndexBasedCompaction.Key)
		addEnabledCollection()

		s.inspector.EXPECT().isFull().Return(false)
		s.inspector.EXPECT().getRemainingCapacity().Return(-1).Maybe()
		s.handler.EXPECT().GetCollection(mock.Anything, s.collectionID).Return(skipped, nil)
		enabledLookups := 0
		s.handler.EXPECT().GetCollection(mock.Anything, enabledCollectionID).
			RunAndReturn(func(context.Context, int64) (*meta.CollectionInfo, error) {
				enabledLookups++
				return &meta.CollectionInfo{ID: enabledCollectionID, Schema: schema}, nil
			})

		for i := 0; i < ticks; i++ {
			s.NoError(s.tr.handleSignal(NewCompactionSignal()))
		}
		s.EqualValues(ticks, enabledLookups, "the enabled collection must be evaluated on every global tick")
	}

	s.Run("autoCompactionDisabledByProperty", func() {
		run(&meta.CollectionInfo{
			ID:     s.collectionID,
			Schema: schema,
			Properties: []*commonpb.KeyValuePair{
				{Key: common.CollectionAutoCompactionKey, Value: "false"},
			},
		})
	})

	s.Run("externalCollection", func() {
		// IsExternal() keys off a field-level ExternalField, so build the
		// external schema on its own field slice rather than reusing the
		// shared one, which the enabled collection also relies on.
		skipped := &meta.CollectionInfo{
			ID: s.collectionID,
			Schema: &schemapb.CollectionSchema{
				ExternalSource: "s3://external",
				Fields: []*schemapb.FieldSchema{
					{
						FieldID:       s.vecFieldID,
						DataType:      schemapb.DataType_FloatVector,
						ExternalField: "vec_col",
					},
				},
			},
		}
		s.Require().True(skipped.IsExternal())
		run(skipped)
	})

	s.Run("invalidCollectionTTL", func() {
		run(&meta.CollectionInfo{
			ID:     s.collectionID,
			Schema: schema,
			Properties: []*commonpb.KeyValuePair{
				{Key: common.CollectionTTLConfigKey, Value: "not-a-number"},
			},
		})
	})
}

// TestCollectionScopedSignalKeepsEarlyReturn pins the unchanged semantics of
// collection-scoped signals: a collection that opts out of auto compaction
// still ends the signal with nil, and a getCompactTime failure still
// surfaces as an error to the caller.
func (s *CompactionTriggerSuite) TestCollectionScopedSignalKeepsEarlyReturn() {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: s.vecFieldID, DataType: schemapb.DataType_FloatVector},
		},
	}

	run := func(coll *meta.CollectionInfo) error {
		// Rebuild the fixture inside the subtest so the mocks are bound to the
		// subtest's T and any unexpected call fails this subtest.
		s.SetupTest()
		pt := paramtable.Get()
		pt.Save(pt.DataCoordCfg.IndexBasedCompaction.Key, "false")
		defer pt.Reset(pt.DataCoordCfg.IndexBasedCompaction.Key)

		s.inspector.EXPECT().isFull().Return(false)
		s.inspector.EXPECT().getRemainingCapacity().Return(-1).Maybe()
		s.handler.EXPECT().GetCollection(mock.Anything, s.collectionID).Return(coll, nil)
		return s.tr.handleSignal(NewCompactionSignal().
			WithCollectionID(s.collectionID).
			WithPartitionID(s.partitionID).
			WithChannel(s.channel))
	}

	s.Run("autoCompactionDisabledByProperty", func() {
		s.NoError(run(&meta.CollectionInfo{
			ID:     s.collectionID,
			Schema: schema,
			Properties: []*commonpb.KeyValuePair{
				{Key: common.CollectionAutoCompactionKey, Value: "false"},
			},
		}))
	})

	s.Run("invalidCollectionTTL", func() {
		s.Error(run(&meta.CollectionInfo{
			ID:     s.collectionID,
			Schema: schema,
			Properties: []*commonpb.KeyValuePair{
				{Key: common.CollectionTTLConfigKey, Value: "not-a-number"},
			},
		}))
	})
}

// TestHandleSignalStopsWhenInspectorFull checks that an automatic signal stops
// planning, without an error, once the inspector is full, while a force
// (manual) signal does not check it.
func (s *CompactionTriggerSuite) TestHandleSignalStopsWhenInspectorFull() {
	const mb = 1024 * 1024
	setup := func() {
		// Rebuild the fixture so the mocks verify their calls when the subtest ends.
		s.SetupTest()
		pt := paramtable.Get()
		for key, value := range map[string]string{
			pt.DataCoordCfg.IndexBasedCompaction.Key:                   "false",
			pt.DataCoordCfg.CompactionPreAllocateIDExpansionFactor.Key: "1",
			pt.DataCoordCfg.SegmentMaxSize.Key:                         "100",
			// Every segment qualifies for single compaction and exceeds the
			// 100MB target size, so each one becomes its own plan.
			pt.DataCoordCfg.SingleCompactionRatioThreshold.Key: "0",
		} {
			pt.Save(key, value)
			s.T().Cleanup(func() { pt.Reset(key) })
		}
		for _, segment := range s.meta.Segments.GetSegments() {
			updated := segment.Clone()
			updated.Binlogs[0].Binlogs[0].MemorySize = 250 * mb
			updated.Stats = storage.BuildStatsFromFieldBinlogs(updated.GetBinlogs(), updated.GetStatslogs(), updated.GetBm25Statslogs(), updated.GetDeltalogs())
			s.meta.Segments.SetSegment(updated.GetID(), updated)
		}
		// Every subtest plans a single group.
		s.handler.EXPECT().GetCollection(mock.Anything, s.collectionID).Return(&meta.CollectionInfo{
			ID: s.collectionID,
			Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
				{FieldID: s.vecFieldID, DataType: schemapb.DataType_FloatVector},
			}},
		}, nil).Once()
		s.inspector.EXPECT().getRemainingCapacity().Return(-1).Maybe()
		s.tr.allocator = meta.NewMockAllocator(s.T())
	}

	s.Run("automatic signal returns nil and plans no further group once full", func() {
		setup()
		// Segment 7 in another partition forms a second group.
		segment := &meta.SegmentInfo{SegmentInfo: s.genSeg(7, 60), LastFlushTime: time.Now()}
		segment.PartitionID = s.partitionID + 1
		segment.Binlogs[0].Binlogs[0].MemorySize = 250 * mb
		s.meta.Segments.SetSegment(7, segment)
		// Every group is prepared, its collection looked up, before any plan
		// is made, so the second group costs a lookup; only planning stops.
		s.handler.EXPECT().GetCollection(mock.Anything, s.collectionID).Return(&meta.CollectionInfo{
			ID: s.collectionID,
			Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
				{FieldID: s.vecFieldID, DataType: schemapb.DataType_FloatVector},
			}},
		}, nil).Once()
		// The inspector is full once one task is submitted.
		submitted := 0
		s.inspector.EXPECT().isFull().RunAndReturn(func() bool { return submitted >= 1 })
		s.inspector.EXPECT().EnqueueCompaction(mock.Anything).RunAndReturn(func(*datapb.CompactionTask) error {
			submitted++
			return nil
		})
		s.NoError(s.tr.handleSignal(NewCompactionSignal()))
		s.Equal(1, submitted)
	})

	s.Run("force signal does not check the inspector", func() {
		setup()
		// No isFull expectation is set, so a call would fail the test.
		s.inspector.EXPECT().EnqueueCompaction(mock.Anything).Return(nil).Times(4)
		s.NoError(s.tr.handleSignal(NewCompactionSignal().
			WithCollectionID(s.collectionID).
			WithPartitionID(s.partitionID).
			WithChannel(s.channel).
			WithSegmentIDs(1, 2, 3, 4).
			WithIsForce(true)))
	})
}

func TestCompactionTriggerSuite(t *testing.T) {
	suite.Run(t, new(CompactionTriggerSuite))
}

func Test_compactionTrigger_generatePlans(t *testing.T) {
	catalog := mocks.NewDataCoordCatalog(t)
	catalog.EXPECT().AlterSegments(mock.Anything, mock.Anything).Return(nil).Maybe()

	vecFieldID := int64(201)
	indexID := int64(1001)

	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{
				FieldID:  vecFieldID,
				DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{
						Key:   common.DimKey,
						Value: "128",
					},
				},
			},
		},
	}

	mock0Allocator := newMock0Allocator(t)

	seg1 := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             1,
			CollectionID:   2,
			PartitionID:    1,
			LastExpireTime: 100,
			NumOfRows:      100,
			MaxRowNum:      300,
			InsertChannel:  "ch1",
			State:          commonpb.SegmentState_Flushed,
			Binlogs: []*datapb.FieldBinlog{
				{
					Binlogs: []*datapb.Binlog{
						{
							EntriesNum:    5,
							LogID:         1,
							TimestampFrom: 1000,
							TimestampTo:   2000,
						},
					},
				},
			},
			Deltalogs: []*datapb.FieldBinlog{
				{
					Binlogs: []*datapb.Binlog{
						{EntriesNum: 5, LogID: 1, MemorySize: 1 * 1024 * 1024},
					},
				},
			},
			IsSorted: true,
		},
	}

	seg2 := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             2,
			CollectionID:   2,
			PartitionID:    1,
			LastExpireTime: 100,
			NumOfRows:      100,
			MaxRowNum:      300,
			InsertChannel:  "ch1",
			State:          commonpb.SegmentState_Flushed,
			Binlogs: []*datapb.FieldBinlog{
				{
					Binlogs: []*datapb.Binlog{
						{
							EntriesNum:    5,
							LogID:         2,
							MemorySize:    3 * 1024 * 1024 * 1024,
							TimestampFrom: 2000,
							TimestampTo:   3000,
						},
					},
				},
			},
			Deltalogs: []*datapb.FieldBinlog{
				{
					Binlogs: []*datapb.Binlog{
						{EntriesNum: 5, LogID: 2},
					},
				},
			},
			IsSorted: true,
		},
	}

	type fields struct {
		meta          *meta.Meta
		indexMeta     *index.IndexMeta
		allocator     allocator.Allocator
		signals       chan *CompactionSignal
		inspector     CompactionInspector
		globalTrigger *time.Ticker
	}
	type args struct {
		segments     []*meta.SegmentInfo
		signal       *CompactionSignal
		compactTime  *view.CompactTime
		expectedSize int64
	}

	metaStore := metacache.NewMetaStore(nil)
	metaStore.PutCollection(&meta.CollectionInfo{
		ID:     2,
		Schema: schema,
		Properties: []*commonpb.KeyValuePair{
			{Key: common.CollectionTTLConfigKey, Value: "0"},
		},
	})

	segIndexes := typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]]()
	segIdx0 := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
	segIdx0.Insert(indexID, &model.SegmentIndex{
		SegmentID:           1,
		CollectionID:        2,
		PartitionID:         1,
		NumRows:             100,
		IndexID:             indexID,
		BuildID:             1,
		NodeID:              0,
		IndexVersion:        1,
		IndexState:          commonpb.IndexState_Finished,
		FailReason:          "",
		IsDeleted:           false,
		CreatedUTCTime:      0,
		IndexFileKeys:       nil,
		IndexSerializedSize: 0,
		WriteHandoff:        false,
	})
	segIndexes.Insert(1, segIdx0)
	segIdx1 := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
	segIdx1.Insert(indexID, &model.SegmentIndex{
		SegmentID:           2,
		CollectionID:        2,
		PartitionID:         1,
		NumRows:             100,
		IndexID:             indexID,
		BuildID:             2,
		NodeID:              0,
		IndexVersion:        1,
		IndexState:          commonpb.IndexState_Finished,
		FailReason:          "",
		IsDeleted:           false,
		CreatedUTCTime:      0,
		IndexFileKeys:       nil,
		IndexSerializedSize: 0,
		WriteHandoff:        false,
	})
	segIndexes.Insert(2, segIdx1)

	// makeSeg builds a minimal flushed segment for two-tier composition
	// tests. size is used both as the row count and as the binlog memory
	// size, for simplicity.
	makeSeg := func(id int64, size int64) *meta.SegmentInfo {
		return &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:            id,
				CollectionID:  2,
				PartitionID:   1,
				NumOfRows:     size,
				InsertChannel: "ch1",
				State:         commonpb.SegmentState_Flushed,
				Binlogs: []*datapb.FieldBinlog{
					{Binlogs: []*datapb.Binlog{{EntriesNum: 5, LogID: id, MemorySize: size}}},
				},
				IsSorted: true,
			},
		}
	}

	// makeMetaWithSegs registers segs in a fresh meta so generatePlans'
	// helper methods (e.g. ShouldRebuildSegmentIndex) can look them up.
	makeMetaWithSegs := func(segs ...*meta.SegmentInfo) (*meta.Meta, *index.IndexMeta) {
		ms := metacache.NewMetaStore(nil)
		segmentsInfo := meta.NewSegmentsInfo(ms)
		sIdxMap := typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]]()
		for _, s := range segs {
			segmentsInfo.SetSegment(s.GetID(), s)
			si := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
			si.Insert(indexID, &model.SegmentIndex{
				SegmentID: s.GetID(), CollectionID: 2, PartitionID: 1,
				IndexID: indexID, BuildID: s.GetID(), IndexVersion: 1,
				IndexState: commonpb.IndexState_Finished,
			})
			sIdxMap.Insert(s.GetID(), si)
		}
		m := &meta.Meta{
			Catalog:   catalog,
			Segments:  segmentsInfo,
			MetaStore: ms,
		}
		im := &index.IndexMeta{
			SegmentIndexes: sIdxMap,
			Indexes: map[UniqueID]map[UniqueID]*model.Index{
				2: {indexID: {
					CollectionID: 2, FieldID: vecFieldID, IndexID: indexID,
					IndexName: "_default_idx", IndexParams: []*commonpb.KeyValuePair{
						{Key: common.IndexTypeKey, Value: "HNSW"},
					},
				}},
			},
		}
		return m, im
	}
	// fieldsWithSegs builds the fields of a case whose meta and index meta come from makeMetaWithSegs.
	fieldsWithSegs := func(alloc allocator.Allocator, segs ...*meta.SegmentInfo) fields {
		m, im := makeMetaWithSegs(segs...)
		return fields{meta: m, indexMeta: im, allocator: alloc}
	}

	// zeroCompactTime is a non-nil, zero-value compactTime. generatePlans
	// evaluates ShouldDoSingleCompaction for every non-force segment, which
	// dereferences compactTime unconditionally, so a nil compactTime would
	// panic whenever a candidate carries any binlog (as makeSeg's segments
	// always do). Tests that are not exercising the force/TTL paths must
	// pass this instead of nil.
	zeroCompactTime := &view.CompactTime{}

	tests := []struct {
		name    string
		fields  fields
		args    args
		want    []wantBucket
		twoTier bool
	}{
		{
			name: "force trigger on large segments",
			fields: fields{
				meta: &meta.Meta{
					Segments: meta.NewSegmentsInfoWithSegments(map[int64]*meta.SegmentInfo{
						1: seg1,
						2: seg2,
					}),
					MetaStore: metaStore,
				},
				indexMeta: &index.IndexMeta{
					SegmentIndexes: segIndexes,
					Indexes: map[UniqueID]map[UniqueID]*model.Index{
						2: {
							indexID: {
								TenantID:     "",
								CollectionID: 2,
								FieldID:      vecFieldID,
								IndexID:      indexID,
								IndexName:    "_default_idx",
								IsDeleted:    false,
								CreateTime:   0,
								TypeParams:   nil,
								IndexParams: []*commonpb.KeyValuePair{
									{
										Key:   common.IndexTypeKey,
										Value: "HNSW",
									},
								},
								IsAutoIndex:     false,
								UserIndexParams: nil,
							},
						},
					},
				},
				allocator:     mock0Allocator,
				signals:       nil,
				inspector:     &spyCompactionInspector{t: t, spyChan: make(chan *datapb.CompactionPlan, 1)},
				globalTrigger: nil,
			},
			args: args{
				segments:     []*meta.SegmentInfo{seg1, seg2},
				signal:       &CompactionSignal{CollectionID: 2, partitionID: 1, channel: "ch1", IsForce: true},
				compactTime:  nil,
				expectedSize: 1024 * 1024 * 1024,
			},
			want: []wantBucket{
				{segmentIDs: []int64{1}, maxSize: 1024 * 1024 * 1024},
				{segmentIDs: []int64{2}, maxSize: 1024 * 1024 * 1024},
			},
		},
		{
			// Five 200-sized segments clear the 85%-of-1024=870 fill-rate
			// gate on their own (1000 >= 870), so they compose into one
			// full-tier bucket. The five smaller segments are all below
			// the fragment threshold (256*0.85=217) but their count (5)
			// stays under MaxFragmentsPerGroup (8), so no fragment-tier
			// bucket is emitted for them: cascading compaction is avoided.
			name:    "full-tier packs five 200-sized segments leaving fragments below maxFragments",
			twoTier: true,
			fields:  fieldsWithSegs(mock0Allocator, makeSeg(1, 200), makeSeg(2, 200), makeSeg(3, 200), makeSeg(4, 200), makeSeg(5, 200), makeSeg(6, 50), makeSeg(7, 45), makeSeg(8, 40), makeSeg(9, 35), makeSeg(10, 30)),
			args: args{
				segments: []*meta.SegmentInfo{
					makeSeg(1, 200), makeSeg(2, 200), makeSeg(3, 200),
					makeSeg(4, 200), makeSeg(5, 200),
					makeSeg(6, 50), makeSeg(7, 45), makeSeg(8, 40),
					makeSeg(9, 35), makeSeg(10, 30),
				},
				signal:       &CompactionSignal{CollectionID: 2, partitionID: 1, channel: "ch1"},
				compactTime:  zeroCompactTime,
				expectedSize: 1024,
			},
			want: []wantBucket{
				{segmentIDs: []int64{1, 2, 3, 4, 5}, maxSize: 1024},
			},
		},
		{
			// 50 segments of residual size 10 total only 500 < 870, so no
			// full-tier bucket forms. But their count (50) exceeds
			// MaxFragmentsPerGroup (8), so they are packed towards
			// middleSize (1024/4=256) instead of being left to accumulate
			// unboundedly.
			name:    "fragment-tier triggers when fragment count exceeds maxFragments",
			twoTier: true,
			fields: fieldsWithSegs(mock0Allocator, func() []*meta.SegmentInfo {
				segs := make([]*meta.SegmentInfo, 50)
				for i := range segs {
					segs[i] = makeSeg(int64(i+1), 10)
				}
				return segs
			}()...),
			args: args{
				segments: func() []*meta.SegmentInfo {
					segs := make([]*meta.SegmentInfo, 50)
					for i := range segs {
						segs[i] = makeSeg(int64(i+1), 10)
					}
					return segs
				}(),
				signal:       &CompactionSignal{CollectionID: 2, partitionID: 1, channel: "ch1"},
				compactTime:  zeroCompactTime,
				expectedSize: 1024,
			},
			want: []wantBucket{
				{segmentIDs: []int64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25}, maxSize: 256},
				{segmentIDs: []int64{26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36, 37, 38, 39, 40, 41, 42, 43, 44, 45, 46, 47, 48, 49, 50}, maxSize: 256},
			},
		},
		{
			// The 900-sized segment already clears the full threshold
			// (870) on its own, so it is excluded from packing altogether
			// (neither prioritized nor compactable). The remaining two
			// 100-sized segments total 200 < 870 and their count (2) is
			// under maxFragments, so no bucket is emitted at all.
			name:    "full segments are excluded from packing",
			twoTier: true,
			fields:  fieldsWithSegs(mock0Allocator, makeSeg(1, 900), makeSeg(2, 100), makeSeg(3, 100)),
			args: args{
				segments: []*meta.SegmentInfo{
					makeSeg(1, 900),
					makeSeg(2, 100), makeSeg(3, 100),
				},
				signal:       &CompactionSignal{CollectionID: 2, partitionID: 1, channel: "ch1"},
				compactTime:  zeroCompactTime,
				expectedSize: 1024,
			},
			want: nil,
		},
		{
			// Two 450-sized segments sum to 900 >= 870, clearing the
			// fill-rate gate without needing a minimum segment count
			// (the full-tier packer only requires >= 2 segments).
			name:    "two segments compose without a minimum segment count",
			twoTier: true,
			fields:  fieldsWithSegs(mock0Allocator, makeSeg(1, 450), makeSeg(2, 450)),
			args: args{
				segments:     []*meta.SegmentInfo{makeSeg(1, 450), makeSeg(2, 450)},
				signal:       &CompactionSignal{CollectionID: 2, partitionID: 1, channel: "ch1"},
				compactTime:  zeroCompactTime,
				expectedSize: 1024,
			},
			want: []wantBucket{
				{segmentIDs: []int64{1, 2}, maxSize: 1024},
			},
		},
		{
			// An 800-sized segment blocks the greedy packer: it is
			// selected first but leaves only 224 capacity, too little
			// for any 300-sized segment. Without the skip-and-retry
			// logic the three 300s would never be tried. The packer
			// skips the 800, packs [300,300,300]=900 (>=870), and
			// leaves the 800 as a non-full leftover.
			name:    "skip blocking large segment to pack smaller ones",
			twoTier: true,
			fields:  fieldsWithSegs(mock0Allocator, makeSeg(1, 800), makeSeg(2, 300), makeSeg(3, 300), makeSeg(4, 300)),
			args: args{
				segments: []*meta.SegmentInfo{
					makeSeg(1, 800), makeSeg(2, 300),
					makeSeg(3, 300), makeSeg(4, 300),
				},
				signal:       &CompactionSignal{CollectionID: 2, partitionID: 1, channel: "ch1"},
				compactTime:  zeroCompactTime,
				expectedSize: 1024,
			},
			want: []wantBucket{
				{segmentIDs: []int64{2, 3, 4}, maxSize: 1024},
			},
		},
		{
			// Similar to the previous case with a different shape:
			// [600,500,500]. The greedy packer selects 600 first,
			// leaving 424 — too little for 500. But 500+500=1000
			// (>=870) is valid. The packer skips 600 and packs the
			// two 500s.
			name:    "skip one large segment so two medium segments can pair",
			twoTier: true,
			fields:  fieldsWithSegs(mock0Allocator, makeSeg(1, 600), makeSeg(2, 500), makeSeg(3, 500)),
			args: args{
				segments: []*meta.SegmentInfo{
					makeSeg(1, 600), makeSeg(2, 500), makeSeg(3, 500),
				},
				signal:       &CompactionSignal{CollectionID: 2, partitionID: 1, channel: "ch1"},
				compactTime:  zeroCompactTime,
				expectedSize: 1024,
			},
			want: []wantBucket{
				{segmentIDs: []int64{2, 3}, maxSize: 1024},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.twoTier {
				Params.Save(Params.DataCoordCfg.TwoTierCompaction.Key, "true")
				defer Params.Save(Params.DataCoordCfg.TwoTierCompaction.Key, "false")
			}

			tr := &compactionTrigger{
				meta:          tt.fields.meta,
				indexMeta:     tt.fields.indexMeta,
				handler:       meta.NewMockHandlerWithMeta(tt.fields.meta),
				allocator:     tt.fields.allocator,
				Signals:       tt.fields.signals,
				inspector:     tt.fields.inspector,
				globalTrigger: tt.fields.globalTrigger,
				closeCh:       lifetime.NewSafeChan(),
				testingOnly:   true,
			}

			got := tr.generatePlans(tt.args.segments, tt.args.signal, tt.args.compactTime, tt.args.expectedSize, 0)
			require.Len(t, got, len(tt.want))
			for i, bucket := range got {
				gotIDs := lo.Map(bucket.segments, func(s *meta.SegmentInfo, _ int) int64 { return s.GetID() })
				sort.Slice(gotIDs, func(a, b int) bool { return gotIDs[a] < gotIDs[b] })
				wantIDs := tt.want[i].segmentIDs
				sort.Slice(wantIDs, func(a, b int) bool { return wantIDs[a] < wantIDs[b] })
				assert.Equal(t, wantIDs, gotIDs, "bucket %d segment IDs", i)
				assert.Equal(t, tt.want[i].maxSize, bucket.maxSize, "bucket %d maxSize", i)
			}
		})
	}
}

func Test_compactionTrigger_generatePlansByTime(t *testing.T) {
	Params.Save(Params.DataCoordCfg.TwoTierCompaction.Key, "true")
	defer Params.Save(Params.DataCoordCfg.TwoTierCompaction.Key, "false")

	catalog := mocks.NewDataCoordCatalog(t)
	catalog.EXPECT().AlterSegments(mock.Anything, mock.Anything).Return(nil).Maybe()

	vecFieldID := int64(201)
	indexID := int64(1001)

	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{
				FieldID:  vecFieldID,
				DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{
						Key:   common.DimKey,
						Value: "128",
					},
				},
			},
		},
	}

	mock0Allocator := newMock0Allocator(t)

	seg1 := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             1,
			CollectionID:   2,
			PartitionID:    1,
			LastExpireTime: 100,
			NumOfRows:      100,
			MaxRowNum:      300,
			InsertChannel:  "ch1",
			State:          commonpb.SegmentState_Flushed,
			Binlogs: []*datapb.FieldBinlog{
				{
					Binlogs: []*datapb.Binlog{
						{
							EntriesNum:    100,
							LogID:         1,
							TimestampFrom: 1000,
							TimestampTo:   2000,
						},
					},
				},
			},
			Deltalogs: []*datapb.FieldBinlog{
				{
					Binlogs: []*datapb.Binlog{
						{EntriesNum: 5, LogID: 1, MemorySize: 1 * 1024 * 1024},
					},
				},
			},
			IsSorted: true,
		},
	}

	seg2 := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             2,
			CollectionID:   2,
			PartitionID:    1,
			LastExpireTime: 100,
			NumOfRows:      100,
			MaxRowNum:      300,
			InsertChannel:  "ch1",
			State:          commonpb.SegmentState_Flushed,
			Binlogs: []*datapb.FieldBinlog{
				{
					Binlogs: []*datapb.Binlog{
						{
							EntriesNum:    100,
							LogID:         2,
							TimestampFrom: 1000,
							TimestampTo:   2000,
						},
					},
				},
			},
			Deltalogs: []*datapb.FieldBinlog{
				{
					Binlogs: []*datapb.Binlog{
						{EntriesNum: 5, LogID: 2},
					},
				},
			},
			IsSorted: true,
		},
	}

	seg3 := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             3,
			CollectionID:   2,
			PartitionID:    1,
			LastExpireTime: 100,
			NumOfRows:      100,
			MaxRowNum:      300,
			InsertChannel:  "ch1",
			State:          commonpb.SegmentState_Flushed,
			Binlogs: []*datapb.FieldBinlog{
				{
					Binlogs: []*datapb.Binlog{
						{
							EntriesNum:    100,
							LogID:         3,
							TimestampFrom: 3000,
							TimestampTo:   4000,
						},
					},
				},
			},
			Deltalogs: []*datapb.FieldBinlog{
				{
					Binlogs: []*datapb.Binlog{
						{EntriesNum: 5, LogID: 3},
					},
				},
			},
			IsSorted: true,
		},
	}

	type fields struct {
		meta          *meta.Meta
		indexMeta     *index.IndexMeta
		allocator     allocator.Allocator
		signals       chan *CompactionSignal
		inspector     CompactionInspector
		globalTrigger *time.Ticker
	}
	type args struct {
		segments     []*meta.SegmentInfo
		signal       *CompactionSignal
		compactTime  *view.CompactTime
		expectedSize int64
	}

	metaStore := metacache.NewMetaStore(nil)
	metaStore.PutCollection(&meta.CollectionInfo{
		ID:     2,
		Schema: schema,
		Properties: []*commonpb.KeyValuePair{
			{Key: common.CollectionTTLConfigKey, Value: "0"},
		},
	})

	segIndexes := typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]]()
	segIdx0 := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
	segIdx0.Insert(indexID, &model.SegmentIndex{
		SegmentID:           1,
		CollectionID:        2,
		PartitionID:         1,
		NumRows:             100,
		IndexID:             indexID,
		BuildID:             1,
		NodeID:              0,
		IndexVersion:        1,
		IndexState:          commonpb.IndexState_Finished,
		FailReason:          "",
		IsDeleted:           false,
		CreatedUTCTime:      0,
		IndexFileKeys:       nil,
		IndexSerializedSize: 0,
		WriteHandoff:        false,
	})
	segIndexes.Insert(1, segIdx0)
	segIdx1 := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
	segIdx1.Insert(indexID, &model.SegmentIndex{
		SegmentID:           2,
		CollectionID:        2,
		PartitionID:         1,
		NumRows:             100,
		IndexID:             indexID,
		BuildID:             2,
		NodeID:              0,
		IndexVersion:        1,
		IndexState:          commonpb.IndexState_Finished,
		FailReason:          "",
		IsDeleted:           false,
		CreatedUTCTime:      0,
		IndexFileKeys:       nil,
		IndexSerializedSize: 0,
		WriteHandoff:        false,
	})
	segIndexes.Insert(2, segIdx1)
	segIdx2 := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
	segIdx2.Insert(indexID, &model.SegmentIndex{
		SegmentID:           3,
		CollectionID:        2,
		PartitionID:         1,
		NumRows:             100,
		IndexID:             indexID,
		BuildID:             3,
		NodeID:              0,
		IndexVersion:        1,
		IndexState:          commonpb.IndexState_Finished,
		FailReason:          "",
		IsDeleted:           false,
		CreatedUTCTime:      0,
		IndexFileKeys:       nil,
		IndexSerializedSize: 0,
		WriteHandoff:        false,
	})
	segIndexes.Insert(3, segIdx2)

	tests := []struct {
		name   string
		fields fields
		args   args
		want   []wantBucket
	}{
		{
			name: "test time-based compaction",
			fields: fields{
				meta: &meta.Meta{
					Segments: meta.NewSegmentsInfoWithSegments(map[int64]*meta.SegmentInfo{
						1: seg1,
						2: seg2,
						3: seg3,
					}),
					MetaStore: metaStore,
				},
				indexMeta: &index.IndexMeta{
					SegmentIndexes: segIndexes,
					Indexes: map[UniqueID]map[UniqueID]*model.Index{
						2: {
							indexID: {
								TenantID:     "",
								CollectionID: 2,
								FieldID:      vecFieldID,
								IndexID:      indexID,
								IndexName:    "_default_idx",
								IsDeleted:    false,
								CreateTime:   0,
								TypeParams:   nil,
								IndexParams: []*commonpb.KeyValuePair{
									{
										Key:   common.IndexTypeKey,
										Value: "HNSW",
									},
								},
								IsAutoIndex:     false,
								UserIndexParams: nil,
							},
						},
					},
				},
				allocator:     mock0Allocator,
				signals:       nil,
				inspector:     &spyCompactionInspector{t: t, spyChan: make(chan *datapb.CompactionPlan, 1)},
				globalTrigger: nil,
			},
			args: args{
				segments:     []*meta.SegmentInfo{seg1, seg2, seg3},
				signal:       &CompactionSignal{CollectionID: 2, partitionID: 1, channel: "ch1", IsForce: false},
				compactTime:  &view.CompactTime{StartTime: 1000, CollectionTTL: time.Hour},
				expectedSize: 1024 * 1024 * 1024,
			},
			// seg1..3 carry only a few KB of residual size against a 1GiB
			// expectedSize, so neither the full-tier fill-rate gate (85%
			// of 1GiB) nor the fragment-tier count gate (3 <= the default
			// MaxFragmentsPerGroup of 8) is cleared: no bucket is emitted.
			// The old algorithm merged these purely because count reached
			// MinSegmentToMerge regardless of actual size; that "squeeze"
			// behavior is exactly what the two-tier algorithm removes.
			want: nil,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tr := &compactionTrigger{
				meta:          tt.fields.meta,
				indexMeta:     tt.fields.indexMeta,
				handler:       meta.NewMockHandlerWithMeta(tt.fields.meta),
				allocator:     tt.fields.allocator,
				Signals:       tt.fields.signals,
				inspector:     tt.fields.inspector,
				globalTrigger: tt.fields.globalTrigger,
				closeCh:       lifetime.NewSafeChan(),
				testingOnly:   true,
			}

			got := tr.generatePlans(tt.args.segments, tt.args.signal, tt.args.compactTime, tt.args.expectedSize, 0)
			require.Len(t, got, len(tt.want))
			for i, bucket := range got {
				gotIDs := lo.Map(bucket.segments, func(s *meta.SegmentInfo, _ int) int64 { return s.GetID() })
				sort.Slice(gotIDs, func(a, b int) bool { return gotIDs[a] < gotIDs[b] })
				wantIDs := tt.want[i].segmentIDs
				sort.Slice(wantIDs, func(a, b int) bool { return wantIDs[a] < wantIDs[b] })
				assert.Equal(t, wantIDs, gotIDs, "bucket %d segment IDs", i)
				assert.Equal(t, tt.want[i].maxSize, bucket.maxSize, "bucket %d maxSize", i)
			}
		})
	}
}

func Test_compactionTrigger_ShouldCompactExpiryWithTTLField(t *testing.T) {
	trigger := &compactionTrigger{}
	// The boundaries below assume the configured quantile applies exactly.
	jitter := Params.DataCoordCfg.SingleCompactionThresholdJitter.GetValue()
	defer Params.Save(Params.DataCoordCfg.SingleCompactionThresholdJitter.Key, jitter)
	Params.Save(Params.DataCoordCfg.SingleCompactionThresholdJitter.Key, "0")
	ts := time.Now()
	segment := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             1,
			CollectionID:   2,
			PartitionID:    1,
			LastExpireTime: 100,
			NumOfRows:      100,
			MaxRowNum:      300,
			InsertChannel:  "ch1",
			State:          commonpb.SegmentState_Flushed,
			ExpirQuantiles: []int64{ts.UnixMicro(), ts.Add(time.Hour).UnixMicro(), ts.Add(2 * time.Hour).UnixMicro(), ts.Add(3 * time.Hour).UnixMicro(), ts.Add(4 * time.Hour).UnixMicro()},
		},
	}

	startTime := tsoutil.ComposeTSByTime(ts.Add(time.Minute))
	ct := &view.CompactTime{StartTime: startTime, CollectionTTL: 0}
	shouldCompact := trigger.ShouldCompactExpiryWithTTLField(ct, segment)
	assert.True(t, shouldCompact)

	startTime = tsoutil.ComposeTSByTime(ts.Add(-1 * time.Hour))
	ct = &view.CompactTime{StartTime: startTime, CollectionTTL: 0}
	shouldCompact = trigger.ShouldCompactExpiryWithTTLField(ct, segment)
	assert.False(t, shouldCompact)

	origin := Params.DataCoordCfg.SingleCompactionRatioThreshold.GetValue()
	defer Params.Save(Params.DataCoordCfg.SingleCompactionRatioThreshold.Key, origin)
	Params.Save(Params.DataCoordCfg.SingleCompactionRatioThreshold.Key, "0.1")
	startTime = tsoutil.ComposeTSByTime(ts.Add(time.Minute))
	ct = &view.CompactTime{StartTime: startTime, CollectionTTL: 0}
	shouldCompact = trigger.ShouldCompactExpiryWithTTLField(ct, segment)
	assert.True(t, shouldCompact)

	Params.Save(Params.DataCoordCfg.SingleCompactionRatioThreshold.Key, "5")
	startTime = tsoutil.ComposeTSByTime(ts.Add(time.Minute))
	ct = &view.CompactTime{StartTime: startTime, CollectionTTL: 0}
	shouldCompact = trigger.ShouldCompactExpiryWithTTLField(ct, segment)
	assert.False(t, shouldCompact)

	segment2 := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             1,
			CollectionID:   2,
			PartitionID:    1,
			LastExpireTime: 100,
			NumOfRows:      100,
			MaxRowNum:      300,
			InsertChannel:  "ch1",
			State:          commonpb.SegmentState_Flushed,
		},
	}

	startTime = tsoutil.ComposeTSByTime(ts.Add(time.Minute))
	ct = &view.CompactTime{StartTime: startTime, CollectionTTL: 0}
	shouldCompact = trigger.ShouldCompactExpiryWithTTLField(ct, segment2)
	assert.False(t, shouldCompact)
}

func Test_compactionTrigger_ShouldCompactExpiryWithTTLField_CommitTimestamp(t *testing.T) {
	trigger := &compactionTrigger{}
	ts := time.Now()

	// expirQuantiles contain very old timestamps (simulating imported data with stale row timestamps)
	oldTs := ts.Add(-24 * time.Hour)
	segment := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:              1,
			CollectionID:    2,
			CommitTimestamp: tsoutil.ComposeTSByTime(ts),
			ExpirQuantiles: []int64{
				oldTs.UnixMicro(),
				oldTs.Add(time.Minute).UnixMicro(),
				oldTs.Add(2 * time.Minute).UnixMicro(),
				oldTs.Add(3 * time.Minute).UnixMicro(),
				oldTs.Add(4 * time.Minute).UnixMicro(),
			},
		},
	}

	// expirQuantiles are based on original row timestamps; ShouldCompactExpiryWithTTLField
	// does not adjust for commit_timestamp, so stale quantiles still trigger compaction.
	startTime := tsoutil.ComposeTSByTime(ts.Add(time.Minute))
	ct := &view.CompactTime{StartTime: startTime, CollectionTTL: 0}
	shouldCompact := trigger.ShouldCompactExpiryWithTTLField(ct, segment)
	assert.True(t, shouldCompact, "stale expirQuantiles should still trigger TTL compaction")
}

func Test_ShouldRebuildSegmentIndex_AutoUpgrade_ScalarUsesCorrectField(t *testing.T) {
	paramtable.Init()
	Params.Save("dataCoord.autoUpgradeSegmentIndex", "true")

	collID, segID, indexID := int64(1), int64(100), int64(10)

	t.Run("scalar auto-upgrade compares CurrentScalarIndexVersion", func(t *testing.T) {
		// Scalar index with CurrentIndexVersion=5 (vector field) but CurrentScalarIndexVersion=1
		// Engine scalar version is 2, so 1 < 2 should trigger rebuild
		segIdx := &model.SegmentIndex{
			SegmentID:                 segID,
			CollectionID:              collID,
			IndexID:                   indexID,
			IndexFileKeys:             []string{"file1"},
			CurrentIndexVersion:       5, // vector version field - should NOT be used for scalar
			CurrentScalarIndexVersion: 1, // scalar version field - should be used
		}
		im := index.NewTestIndexMeta(collID, segID, indexID, "INVERTED", segIdx)

		mockVM := index.NewMockVersionManager(t)
		mockVM.On("ResolveScalarIndexVersion").Return(int32(2)).Maybe()

		trigger := &compactionTrigger{
			meta:                      &meta.Meta{IndexCatalog: im},
			indexMeta:                 im,
			indexEngineVersionManager: mockVM,
		}

		segment := &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{ID: segID, CollectionID: collID}}
		assert.True(t, trigger.ShouldRebuildSegmentIndex(segment))
	})

	t.Run("scalar auto-upgrade no rebuild when version matches", func(t *testing.T) {
		segIdx := &model.SegmentIndex{
			SegmentID:                 segID,
			CollectionID:              collID,
			IndexID:                   indexID,
			IndexFileKeys:             []string{"file1"},
			CurrentIndexVersion:       1, // vector version - irrelevant
			CurrentScalarIndexVersion: 2, // matches engine version
		}
		im := index.NewTestIndexMeta(collID, segID, indexID, "INVERTED", segIdx)

		mockVM := index.NewMockVersionManager(t)
		mockVM.On("ResolveScalarIndexVersion").Return(int32(2)).Maybe()

		trigger := &compactionTrigger{
			meta:                      &meta.Meta{IndexCatalog: im},
			indexMeta:                 im,
			indexEngineVersionManager: mockVM,
		}

		segment := &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{ID: segID, CollectionID: collID}}
		assert.False(t, trigger.ShouldRebuildSegmentIndex(segment))
	})

	Params.Save("dataCoord.autoUpgradeSegmentIndex", "false")
}

func Test_ShouldRebuildSegmentIndex_LegacyRowDomain(t *testing.T) {
	paramtable.Init()
	Params.Save("dataCoord.autoUpgradeSegmentIndex", "false")

	collID, segID, indexID := int64(1), int64(100), int64(10)

	t.Run("no rebuild while resolved scalar version < 4", func(t *testing.T) {
		segIdx := &model.SegmentIndex{
			SegmentID:                 segID,
			CollectionID:              collID,
			IndexID:                   indexID,
			IndexState:                commonpb.IndexState_Finished,
			IndexFileKeys:             []string{"file1"},
			CurrentScalarIndexVersion: 3,
			LegacyRowDomain:           true,
		}
		im := index.NewTestIndexMeta(collID, segID, indexID, "BITMAP", segIdx)
		mockVM := index.NewMockVersionManager(t)
		mockVM.On("ResolveScalarIndexVersion").Return(int32(3)).Maybe()

		trigger := &compactionTrigger{
			meta:                      &meta.Meta{IndexCatalog: im},
			indexMeta:                 im,
			indexEngineVersionManager: mockVM,
		}
		segment := &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{ID: segID, CollectionID: collID}}
		assert.False(t, trigger.ShouldRebuildSegmentIndex(segment))
	})

	t.Run("triggers rebuild when resolved scalar version >= 4", func(t *testing.T) {
		for _, segIdx := range []*model.SegmentIndex{
			{
				SegmentID:                 segID,
				CollectionID:              collID,
				IndexID:                   indexID,
				IndexState:                commonpb.IndexState_Finished,
				IndexFileKeys:             []string{"file1"},
				CurrentScalarIndexVersion: 3,
				LegacyRowDomain:           true,
			},
			{
				SegmentID:                 segID,
				CollectionID:              collID,
				IndexID:                   indexID,
				IndexState:                commonpb.IndexState_Finished,
				ArtifactPresent:           true,
				CurrentScalarIndexVersion: 3,
				LegacyRowDomain:           true,
			},
		} {
			im := index.NewTestIndexMeta(collID, segID, indexID, "BITMAP", segIdx)
			mockVM := index.NewMockVersionManager(t)
			mockVM.On("ResolveScalarIndexVersion").Return(int32(4)).Maybe()

			trigger := &compactionTrigger{
				meta:                      &meta.Meta{IndexCatalog: im},
				indexMeta:                 im,
				indexEngineVersionManager: mockVM,
			}
			segment := &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{ID: segID, CollectionID: collID}}
			assert.True(t, trigger.ShouldRebuildSegmentIndex(segment))
		}
	})

	t.Run("skips deleted, unfinished, or artifactless legacy segment index", func(t *testing.T) {
		cases := []*model.SegmentIndex{
			{SegmentID: segID, CollectionID: collID, IndexID: indexID, IndexState: commonpb.IndexState_Finished, IndexFileKeys: []string{"file1"}, LegacyRowDomain: true, IsDeleted: true},
			{SegmentID: segID, CollectionID: collID, IndexID: indexID, IndexState: commonpb.IndexState_InProgress, IndexFileKeys: []string{"file1"}, LegacyRowDomain: true},
			{SegmentID: segID, CollectionID: collID, IndexID: indexID, IndexState: commonpb.IndexState_Finished, LegacyRowDomain: true},
		}
		for _, segIdx := range cases {
			im := index.NewTestIndexMeta(collID, segID, indexID, "BITMAP", segIdx)
			mockVM := index.NewMockVersionManager(t)
			mockVM.On("ResolveScalarIndexVersion").Return(int32(4)).Maybe()
			trigger := &compactionTrigger{
				meta:                      &meta.Meta{IndexCatalog: im},
				indexMeta:                 im,
				indexEngineVersionManager: mockVM,
			}
			segment := &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{ID: segID, CollectionID: collID}}
			assert.False(t, trigger.ShouldRebuildSegmentIndex(segment))
		}
	})
}

func Test_ShouldRebuildSegmentIndex_ForceRebuild_ScalarUsesCorrectField(t *testing.T) {
	paramtable.Init()
	Params.Save("dataCoord.autoUpgradeSegmentIndex", "false")

	collID, segID, indexID := int64(1), int64(100), int64(10)

	t.Run("scalar force-rebuild compares CurrentScalarIndexVersion", func(t *testing.T) {
		Params.Save("dataCoord.forceRebuildScalarSegmentIndex", "true")
		Params.Save("dataCoord.targetScalarIndexVersion", "3")
		defer func() {
			Params.Save("dataCoord.forceRebuildScalarSegmentIndex", "false")
			Params.Save("dataCoord.targetScalarIndexVersion", "-1")
		}()

		// CurrentScalarIndexVersion=2 != resolved target=3, should trigger
		segIdx := &model.SegmentIndex{
			SegmentID:                 segID,
			CollectionID:              collID,
			IndexID:                   indexID,
			IndexFileKeys:             []string{"file1"},
			CurrentIndexVersion:       3, // vector version - should NOT be used
			CurrentScalarIndexVersion: 2, // scalar version - should be used
		}
		im := index.NewTestIndexMeta(collID, segID, indexID, "INVERTED", segIdx)

		mockVM := index.NewMockVersionManager(t)
		mockVM.On("ResolveScalarIndexVersion").Return(int32(3)).Maybe()

		trigger := &compactionTrigger{
			meta:                      &meta.Meta{IndexCatalog: im},
			indexMeta:                 im,
			indexEngineVersionManager: mockVM,
		}

		segment := &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{ID: segID, CollectionID: collID}}
		assert.True(t, trigger.ShouldRebuildSegmentIndex(segment))
	})

	t.Run("scalar force-rebuild no trigger when version matches resolved target", func(t *testing.T) {
		Params.Save("dataCoord.forceRebuildScalarSegmentIndex", "true")
		Params.Save("dataCoord.targetScalarIndexVersion", "3")
		defer func() {
			Params.Save("dataCoord.forceRebuildScalarSegmentIndex", "false")
			Params.Save("dataCoord.targetScalarIndexVersion", "-1")
		}()

		segIdx := &model.SegmentIndex{
			SegmentID:                 segID,
			CollectionID:              collID,
			IndexID:                   indexID,
			IndexFileKeys:             []string{"file1"},
			CurrentIndexVersion:       1, // irrelevant
			CurrentScalarIndexVersion: 3, // matches resolved target
		}
		im := index.NewTestIndexMeta(collID, segID, indexID, "INVERTED", segIdx)

		mockVM := index.NewMockVersionManager(t)
		mockVM.On("ResolveScalarIndexVersion").Return(int32(3)).Maybe()

		trigger := &compactionTrigger{
			meta:                      &meta.Meta{IndexCatalog: im},
			indexMeta:                 im,
			indexEngineVersionManager: mockVM,
		}

		segment := &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{ID: segID, CollectionID: collID}}
		assert.False(t, trigger.ShouldRebuildSegmentIndex(segment))
	})
}

func Test_ShouldRebuildSegmentIndex_ForceRebuild_TargetExceedsMax_Converges(t *testing.T) {
	paramtable.Init()
	Params.Save("dataCoord.autoUpgradeSegmentIndex", "false")

	collID, segID, indexID := int64(1), int64(100), int64(10)

	t.Run("vec force-rebuild with target>max converges after clamp", func(t *testing.T) {
		Params.Save("dataCoord.forceRebuildSegmentIndex", "true")
		Params.Save("dataCoord.targetVecIndexVersion", "30")
		defer func() {
			Params.Save("dataCoord.forceRebuildSegmentIndex", "false")
			Params.Save("dataCoord.targetVecIndexVersion", "-1")
		}()

		// Index was already rebuilt to clamped version (20), should NOT trigger again
		segIdx := &model.SegmentIndex{
			SegmentID:           segID,
			CollectionID:        collID,
			IndexID:             indexID,
			IndexFileKeys:       []string{"file1"},
			CurrentIndexVersion: 20, // matches resolved (clamped) target
		}
		im := index.NewTestIndexMeta(collID, segID, indexID, "HNSW", segIdx)

		mockVM := index.NewMockVersionManager(t)
		// ResolveVecIndexVersion clamps target=30 to max=20
		mockVM.On("ResolveVecIndexVersion").Return(int32(20)).Maybe()

		trigger := &compactionTrigger{
			meta:                      &meta.Meta{IndexCatalog: im},
			indexMeta:                 im,
			indexEngineVersionManager: mockVM,
		}

		segment := &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{ID: segID, CollectionID: collID}}
		assert.False(t, trigger.ShouldRebuildSegmentIndex(segment))
	})

	t.Run("scalar force-rebuild with target>max converges after clamp", func(t *testing.T) {
		Params.Save("dataCoord.forceRebuildScalarSegmentIndex", "true")
		Params.Save("dataCoord.targetScalarIndexVersion", "10")
		defer func() {
			Params.Save("dataCoord.forceRebuildScalarSegmentIndex", "false")
			Params.Save("dataCoord.targetScalarIndexVersion", "-1")
		}()

		// Index was already rebuilt to clamped version (5), should NOT trigger again
		segIdx := &model.SegmentIndex{
			SegmentID:                 segID,
			CollectionID:              collID,
			IndexID:                   indexID,
			IndexFileKeys:             []string{"file1"},
			CurrentScalarIndexVersion: 5, // matches resolved (clamped) target
		}
		im := index.NewTestIndexMeta(collID, segID, indexID, "INVERTED", segIdx)

		mockVM := index.NewMockVersionManager(t)
		// ResolveScalarIndexVersion clamps target=10 to max=5
		mockVM.On("ResolveScalarIndexVersion").Return(int32(5)).Maybe()

		trigger := &compactionTrigger{
			meta:                      &meta.Meta{IndexCatalog: im},
			indexMeta:                 im,
			indexEngineVersionManager: mockVM,
		}

		segment := &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{ID: segID, CollectionID: collID}}
		assert.False(t, trigger.ShouldRebuildSegmentIndex(segment))
	})
}

// hasTooManyDeletions reads three independent thresholds off Stats. Make
// sure each one fires on its own, that all-zero stats don't fire, and that
// nil Stats lazily initializes (no panic, no false positive).
func TestHasTooManyDeletions(t *testing.T) {
	saveKeys := map[string]string{
		Params.DataCoordCfg.SingleCompactionDeltalogMaxNum.Key:  Params.DataCoordCfg.SingleCompactionDeltalogMaxNum.GetValue(),
		Params.DataCoordCfg.SingleCompactionRatioThreshold.Key:  Params.DataCoordCfg.SingleCompactionRatioThreshold.GetValue(),
		Params.DataCoordCfg.SingleCompactionDeltaLogMaxSize.Key: Params.DataCoordCfg.SingleCompactionDeltaLogMaxSize.GetValue(),
		Params.DataCoordCfg.SingleCompactionThresholdJitter.Key: Params.DataCoordCfg.SingleCompactionThresholdJitter.GetValue(),
	}
	defer func() {
		for k, v := range saveKeys {
			Params.Save(k, v)
		}
	}()
	Params.Save(Params.DataCoordCfg.SingleCompactionDeltalogMaxNum.Key, "10")
	Params.Save(Params.DataCoordCfg.SingleCompactionRatioThreshold.Key, "0.2")
	Params.Save(Params.DataCoordCfg.SingleCompactionDeltaLogMaxSize.Key, "1024")
	Params.Save(Params.DataCoordCfg.SingleCompactionThresholdJitter.Key, "0")

	cases := []struct {
		name    string
		stats   *datapb.Statistics
		numRows int64
		want    bool
	}{
		{
			name:    "no stats no deletions",
			stats:   nil,
			numRows: 100,
			want:    false,
		},
		{
			name:    "all zero stats does not fire",
			stats:   &datapb.Statistics{},
			numRows: 100,
			want:    false,
		},
		{
			name:    "exceeds delta file count",
			stats:   &datapb.Statistics{DeltaBinlogCount: 11},
			numRows: 100,
			want:    true,
		},
		{
			name:    "delta file count at threshold (>, not >=)",
			stats:   &datapb.Statistics{DeltaBinlogCount: 10},
			numRows: 100,
			want:    false,
		},
		{
			name:    "exceeds delete ratio",
			stats:   &datapb.Statistics{DeleteNumRows: 25},
			numRows: 100,
			want:    true,
		},
		{
			name:    "ratio just below threshold",
			stats:   &datapb.Statistics{DeleteNumRows: 19},
			numRows: 100,
			want:    false,
		},
		{
			name:    "exceeds delta size",
			stats:   &datapb.Statistics{DeltaBinlogSize: 2048},
			numRows: 100,
			want:    true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			segment := &meta.SegmentInfo{
				SegmentInfo: &datapb.SegmentInfo{ID: 1, NumOfRows: tc.numRows, Stats: tc.stats},
			}
			assert.Equal(t, tc.want, policy.HasTooManyDeletions(segment))
		})
	}
}

// The TTL-field expiration is jittered in time by (multiplier-1) x the width
// of the quantile step, so same-aged segments do not expire into compaction
// simultaneously, at the default jitter.
func Test_compactionTrigger_ShouldCompactExpiryWithTTLField_Jitter(t *testing.T) {
	trigger := &compactionTrigger{}
	for _, item := range []*paramtable.ParamItem{
		&Params.DataCoordCfg.SingleCompactionRatioThreshold,
		&Params.DataCoordCfg.SingleCompactionThresholdJitter,
	} {
		origin := item.GetValue()
		defer Params.Save(item.Key, origin)
	}
	Params.Save(Params.DataCoordCfg.SingleCompactionRatioThreshold.Key, "0.2")
	Params.Save(Params.DataCoordCfg.SingleCompactionThresholdJitter.Key, "0.25")

	// Quantiles one hour apart: the jitter delays the first quantile's
	// expiration by up to 15 minutes.
	ts := time.Now()
	newSegment := func(id int64) *meta.SegmentInfo {
		return &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID:             id,
			NumOfRows:      100,
			ExpirQuantiles: []int64{ts.UnixMicro(), ts.Add(time.Hour).UnixMicro(), ts.Add(2 * time.Hour).UnixMicro(), ts.Add(3 * time.Hour).UnixMicro(), ts.Add(4 * time.Hour).UnixMicro()},
		}}
	}
	var late, early int64
	for id := int64(1); id < 10000 && (late == 0 || early == 0); id++ {
		switch m := policy.SingleCompactionThresholdMultiplier(id); {
		case m >= 1.2 && late == 0:
			late = id
		case m < 1.05 && early == 0:
			early = id
		}
	}
	// Five minutes past the first quantile: the lightly jittered segment has
	// expired, the heavily jittered one has not.
	ct := &view.CompactTime{StartTime: tsoutil.ComposeTSByTime(ts.Add(5 * time.Minute))}
	assert.True(t, trigger.ShouldCompactExpiryWithTTLField(ct, newSegment(early)))
	assert.False(t, trigger.ShouldCompactExpiryWithTTLField(ct, newSegment(late)))
	// Twenty minutes past, both have.
	ct = &view.CompactTime{StartTime: tsoutil.ComposeTSByTime(ts.Add(20 * time.Minute))}
	assert.True(t, trigger.ShouldCompactExpiryWithTTLField(ct, newSegment(late)))

	// Fewer rows with a positive TTL than quantile slots: the slots past them
	// hold the never-expire sentinel. The jitter must not measure a step
	// against it, or the expiration is pushed out of reach.
	sentinel := func(id int64, quantiles ...int64) *meta.SegmentInfo {
		return &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{ID: id, NumOfRows: 100, ExpirQuantiles: quantiles}}
	}
	ct = &view.CompactTime{StartTime: tsoutil.ComposeTSByTime(ts.Add(time.Minute))}
	assert.True(t, trigger.ShouldCompactExpiryWithTTLField(ct,
		sentinel(late, ts.UnixMicro(), math.MaxInt64, math.MaxInt64, math.MaxInt64, math.MaxInt64)))
	// With a real lower neighbor the jitter falls back to the step below.
	Params.Save(Params.DataCoordCfg.SingleCompactionRatioThreshold.Key, "0.4")
	ct = &view.CompactTime{StartTime: tsoutil.ComposeTSByTime(ts.Add(time.Hour + 5*time.Minute))}
	assert.False(t, trigger.ShouldCompactExpiryWithTTLField(ct,
		sentinel(late, ts.UnixMicro(), ts.Add(time.Hour).UnixMicro(), math.MaxInt64, math.MaxInt64, math.MaxInt64)))
	ct = &view.CompactTime{StartTime: tsoutil.ComposeTSByTime(ts.Add(time.Hour + 20*time.Minute))}
	assert.True(t, trigger.ShouldCompactExpiryWithTTLField(ct,
		sentinel(late, ts.UnixMicro(), ts.Add(time.Hour).UnixMicro(), math.MaxInt64, math.MaxInt64, math.MaxInt64)))
	Params.Save(Params.DataCoordCfg.SingleCompactionRatioThreshold.Key, "0.2")

	Params.Save(Params.DataCoordCfg.SingleCompactionThresholdJitter.Key, "0")
	ct = &view.CompactTime{StartTime: tsoutil.ComposeTSByTime(ts.Add(5 * time.Minute))}
	assert.True(t, trigger.ShouldCompactExpiryWithTTLField(ct, newSegment(late)))
}

// Expired-entities candidates are retention, not delete-driven accumulation,
// so a steady delete stream cannot starve TTL cleanup.
func Test_compactionTrigger_ExpiryIsRetentionClass(t *testing.T) {
	trigger := &compactionTrigger{}
	origin := Params.DataCoordCfg.SingleCompactionThresholdJitter.GetValue()
	defer Params.Save(Params.DataCoordCfg.SingleCompactionThresholdJitter.Key, origin)
	Params.Save(Params.DataCoordCfg.SingleCompactionThresholdJitter.Key, "0")

	ts := time.Now()
	segment := &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
		ID:              1,
		NumOfRows:       100,
		CommitTimestamp: tsoutil.ComposeTSByTime(ts.Add(-2 * time.Hour)),
	}}
	ct := &view.CompactTime{
		StartTime:  tsoutil.ComposeTSByTime(ts),
		ExpireTime: tsoutil.ComposeTSByTime(ts.Add(-time.Hour)),
	}
	assert.Equal(t, policy.SingleReasonRetention, trigger.singleCompactionReason(segment, ct))
}

// A collection-scoped signal plans no single compaction: the planner is
// handed an admission with nothing eligible, so neither a rewrite nor a merge
// of those segments happens before the next global round.
func Test_compactionTrigger_TargetedSignalPlansNoSingleCompaction(t *testing.T) {
	assert.True(t, NewCompactionSignal().isGlobal())
	assert.False(t, NewCompactionSignal().WithCollectionID(1).isGlobal())

	trigger := &compactionTrigger{}
	none := newSingleAdmission(nil, 0, nil)
	segment := &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{ID: 1, NumOfRows: 100}}
	isSingle, heldBack := none.single(trigger, segment, &view.CompactTime{})
	assert.False(t, isSingle)
	assert.False(t, heldBack)

	eligible := []*policy.SingleCandidate{policy.NewSingleCandidate(segment, policy.SingleReasonAccumulation)}
	deferred := newSingleAdmission(nil, 1, eligible)
	isSingle, heldBack = deferred.single(trigger, segment, &view.CompactTime{})
	assert.False(t, isSingle)
	assert.True(t, heldBack)

	admitted := newSingleAdmission(eligible, 0, eligible)
	isSingle, heldBack = admitted.single(trigger, segment, &view.CompactTime{})
	assert.True(t, isSingle)
	assert.False(t, heldBack)
}

// With the global loop not running (auto compaction disabled globally while a
// collection enables it), collection-scoped signals plan single compaction
// themselves; while it runs, only the global round does.
func Test_compactionTrigger_SingleCompactionWithoutGlobalLoop(t *testing.T) {
	paramtable.Init()
	key := Params.DataCoordCfg.EnableAutoCompaction.Key
	saved := Params.DataCoordCfg.EnableAutoCompaction.GetValue()
	t.Cleanup(func() { Params.Save(key, saved) })

	collectionSignal := NewCompactionSignal().WithCollectionID(1)

	Params.Save(key, "false")
	trigger := NewCompactionTrigger(nil, nil, nil, nil, nil, nil)
	trigger.globalTrigger = time.NewTicker(time.Hour)
	defer trigger.globalTrigger.Stop()
	trigger.schedule() // returns at once: the global loop does not start
	assert.True(t, trigger.plansSingleCompaction(collectionSignal))
	assert.True(t, trigger.plansSingleCompaction(NewCompactionSignal()))

	Params.Save(key, "true")
	trigger = NewCompactionTrigger(nil, nil, nil, nil, nil, nil)
	trigger.globalTrigger = time.NewTicker(time.Hour)
	done := make(chan struct{})
	go func() {
		defer close(done)
		trigger.schedule()
	}()
	assert.Eventually(t, trigger.globalLoopRunning.Load, 5*time.Second, 10*time.Millisecond)
	assert.False(t, trigger.plansSingleCompaction(collectionSignal))
	assert.True(t, trigger.plansSingleCompaction(NewCompactionSignal()))
	trigger.closeCh.Close()
	<-done
	assert.True(t, trigger.plansSingleCompaction(collectionSignal), "the flag clears when the loop exits")
}

// The jittered deleted-rows ratio is capped at 1, so a fully deleted segment
// qualifies even when the configured threshold times the segment's multiplier
// exceeds 1.
func TestHasTooManyDeletionsRatioCappedAtOne(t *testing.T) {
	saveKeys := map[string]string{
		Params.DataCoordCfg.SingleCompactionDeltalogMaxNum.Key:  Params.DataCoordCfg.SingleCompactionDeltalogMaxNum.GetValue(),
		Params.DataCoordCfg.SingleCompactionRatioThreshold.Key:  Params.DataCoordCfg.SingleCompactionRatioThreshold.GetValue(),
		Params.DataCoordCfg.SingleCompactionDeltaLogMaxSize.Key: Params.DataCoordCfg.SingleCompactionDeltaLogMaxSize.GetValue(),
		Params.DataCoordCfg.SingleCompactionThresholdJitter.Key: Params.DataCoordCfg.SingleCompactionThresholdJitter.GetValue(),
	}
	defer func() {
		for k, v := range saveKeys {
			Params.Save(k, v)
		}
	}()
	Params.Save(Params.DataCoordCfg.SingleCompactionDeltalogMaxNum.Key, "10")
	Params.Save(Params.DataCoordCfg.SingleCompactionDeltaLogMaxSize.Key, "1024")
	Params.Save(Params.DataCoordCfg.SingleCompactionRatioThreshold.Key, "1")
	Params.Save(Params.DataCoordCfg.SingleCompactionThresholdJitter.Key, "0.25")
	require.Greater(t, policy.SingleCompactionThresholdMultiplier(1), 1.0)

	// Every row deleted, in a few small deltalogs: only the ratio can fire.
	segment := &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
		ID: 1, NumOfRows: 100,
		Stats: &datapb.Statistics{DeleteNumRows: 100, DeltaBinlogCount: 2, DeltaBinlogSize: 64},
	}}
	assert.True(t, policy.HasTooManyDeletions(segment))
	segment.Stats.DeleteNumRows = 99
	assert.False(t, policy.HasTooManyDeletions(segment), "below the capped threshold")
}

// The jittered expired-entities ratio is capped at 1 as well, so a segment
// whose rows have all expired is a retention candidate at ratio threshold 1.
func Test_compactionTrigger_ExpiryRatioCappedAtOne(t *testing.T) {
	trigger := &compactionTrigger{}
	for item, value := range map[*paramtable.ParamItem]string{
		&Params.DataCoordCfg.SingleCompactionRatioThreshold:  "1",
		&Params.DataCoordCfg.SingleCompactionThresholdJitter: "0.25",
	} {
		key, saved := item.Key, item.GetValue()
		Params.Save(key, value)
		t.Cleanup(func() { Params.Save(key, saved) })
	}
	require.Greater(t, policy.SingleCompactionThresholdMultiplier(1), 1.0)

	ts := time.Now()
	segment := &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
		ID:              1,
		NumOfRows:       100,
		CommitTimestamp: tsoutil.ComposeTSByTime(ts.Add(-2 * time.Hour)),
	}}
	ct := &view.CompactTime{
		StartTime:  tsoutil.ComposeTSByTime(ts),
		ExpireTime: tsoutil.ComposeTSByTime(ts.Add(-time.Hour)),
	}
	assert.Equal(t, policy.SingleReasonRetention, trigger.singleCompactionReason(segment, ct))
}

// When no global round runs, a collection-scoped round that deferred single
// compaction candidates arms one retry for the collection: a plain signal
// sent after the global cadence, re-armed if it cannot be queued, canceled
// when the trigger stops.
func Test_compactionTrigger_DeferredRetrySignalsCollection(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	pt.Save(pt.DataCoordCfg.EnableAutoCompaction.Key, "false")
	t.Cleanup(func() { pt.Reset(pt.DataCoordCfg.EnableAutoCompaction.Key) })
	trigger := NewCompactionTrigger(nil, nil, nil, meta.NewMockAllocator(t), nil, nil)

	pendingRetries := func() map[int64]*time.Timer {
		trigger.deferredRetryMu.Lock()
		defer trigger.deferredRetryMu.Unlock()
		return maps.Clone(trigger.deferredRetries)
	}

	// One retry per collection is pending at a time, and it waits for the
	// global cadence rather than firing at once.
	trigger.armDeferredRetry(7)
	trigger.armDeferredRetry(7)
	pending := pendingRetries()
	require.Len(t, pending, 1)
	require.True(t, pending[7].Stop(), "the retry is still waiting")

	trigger.fireDeferredRetry(7)
	select {
	case signal := <-trigger.Signals:
		assert.EqualValues(t, 7, signal.CollectionID)
		assert.False(t, signal.IsForce)
		assert.False(t, signal.isGlobal())
		assert.Empty(t, signal.segmentIDs)
	default:
		t.Fatal("the retry sent no signal")
	}
	assert.Empty(t, pendingRetries())

	// A retry that cannot be queued is armed again rather than dropped.
	for len(trigger.Signals) < cap(trigger.Signals) {
		trigger.Signals <- NewCompactionSignal()
	}
	trigger.fireDeferredRetry(7)
	assert.Contains(t, pendingRetries(), int64(7))

	// Stopping the trigger cancels the pending retries and arms no new one.
	trigger.Stop()
	assert.Empty(t, pendingRetries())
	trigger.armDeferredRetry(8)
	assert.Empty(t, pendingRetries())
}

// With auto compaction disabled globally and enabled on the collection, no
// global round runs and the collection's own signals plan single compaction
// through admission. The candidates a round defers are retried by the trigger
// once the bucket has refilled, so they are compacted even if the collection
// never flushes again.
func (s *CompactionTriggerSuite) TestCollectionSignalRetriesDeferredWithoutGlobalLoop() {
	const mb = 1024 * 1024
	pt := paramtable.Get()
	for key, value := range map[string]string{
		pt.DataCoordCfg.EnableAutoCompaction.Key:                   "false",
		pt.DataCoordCfg.IndexBasedCompaction.Key:                   "false",
		pt.DataCoordCfg.CompactionPreAllocateIDExpansionFactor.Key: "1",
		pt.DataCoordCfg.SegmentMaxSize.Key:                         "100",
		// Every segment qualifies for single compaction and exceeds the
		// 100MB target size, so each one becomes its own plan.
		pt.DataCoordCfg.SingleCompactionRatioThreshold.Key:    "0",
		pt.DataCoordCfg.SingleCompactionThresholdJitter.Key:   "0",
		pt.DataCoordCfg.SingleCompactionRateLimitTokens.Key:   "2",
		pt.DataCoordCfg.SingleCompactionRateLimitInterval.Key: "60",
	} {
		pt.Save(key, value)
		s.T().Cleanup(func() { pt.Reset(key) })
	}
	resetSingleCompactionAdmitterForTest()
	s.T().Cleanup(resetSingleCompactionAdmitterForTest)
	for _, segment := range s.meta.Segments.GetSegments() {
		updated := segment.Clone()
		updated.Binlogs[0].Binlogs[0].MemorySize = 250 * mb
		updated.Stats = storage.BuildStatsFromFieldBinlogs(updated.GetBinlogs(), updated.GetStatslogs(), updated.GetBm25Statslogs(), updated.GetDeltalogs())
		s.meta.Segments.SetSegment(updated.GetID(), updated)
	}
	s.handler.EXPECT().GetCollection(mock.Anything, s.collectionID).Return(&meta.CollectionInfo{
		ID: s.collectionID,
		Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
			{FieldID: s.vecFieldID, DataType: schemapb.DataType_FloatVector},
		}},
		Properties: []*commonpb.KeyValuePair{{Key: common.CollectionAutoCompactionKey, Value: "true"}},
	}, nil)
	s.tr.allocator = meta.NewMockAllocator(s.T())
	s.inspector.EXPECT().isFull().Return(false)
	s.inspector.EXPECT().getRemainingCapacity().Return(-1)
	submitted := 0
	s.inspector.EXPECT().EnqueueCompaction(mock.Anything).RunAndReturn(func(*datapb.CompactionTask) error {
		submitted++
		return nil
	})
	pendingRetry := func() bool {
		s.tr.deferredRetryMu.Lock()
		defer s.tr.deferredRetryMu.Unlock()
		_, pending := s.tr.deferredRetries[s.collectionID]
		return pending
	}

	s.NoError(s.tr.handleSignal(NewCompactionSignal().
		WithCollectionID(s.collectionID).
		WithPartitionID(s.partitionID).
		WithChannel(s.channel)))
	s.Equal(2, submitted, "the budget admits two of the six eligible segments")
	s.True(pendingRetry(), "a retry is armed for the deferred candidates")

	// The retry fires once the bucket has refilled; no flush is involved.
	resetSingleCompactionAdmitterForTest()
	s.tr.fireDeferredRetry(s.collectionID)
	s.False(pendingRetry())
	var retry *CompactionSignal
	select {
	case retry = <-s.tr.Signals:
	default:
		s.FailNow("the retry sent no signal")
	}
	s.Equal(s.collectionID, retry.CollectionID)
	s.False(retry.IsForce)
	s.Empty(retry.segmentIDs)
	s.NoError(s.tr.handleSignal(retry))
	s.Equal(4, submitted, "the retry round admits the next two")
	s.True(pendingRetry(), "two candidates are still deferred, so the next retry is armed")
}

// A deferred retry that reaches the worker while the inspector is full must
// not be lost: the round returns before admission, so the retry is re-armed
// for when the inspector has room again.
func (s *CompactionTriggerSuite) TestDeferredRetryReArmedWhenInspectorFull() {
	pt := paramtable.Get()
	pt.Save(pt.DataCoordCfg.EnableAutoCompaction.Key, "false")
	s.T().Cleanup(func() { pt.Reset(pt.DataCoordCfg.EnableAutoCompaction.Key) })
	pendingRetry := func() bool {
		s.tr.deferredRetryMu.Lock()
		defer s.tr.deferredRetryMu.Unlock()
		_, pending := s.tr.deferredRetries[s.collectionID]
		return pending
	}

	s.tr.allocator = meta.NewMockAllocator(s.T())
	s.tr.armDeferredRetry(s.collectionID)
	s.tr.fireDeferredRetry(s.collectionID)
	s.False(pendingRetry(), "firing consumes the pending retry")
	var retry *CompactionSignal
	select {
	case retry = <-s.tr.Signals:
	default:
		s.FailNow("the retry sent no signal")
	}

	// The inspector is full: the retry round returns at once, before it
	// looks at any candidate, and arms the next retry instead of dropping it.
	s.inspector.EXPECT().isFull().Return(true).Once()
	s.NoError(s.tr.handleSignal(retry))
	s.True(pendingRetry(), "the retry is re-armed while the inspector is full")

	// A global signal under the same back-pressure arms nothing: the global
	// loop itself is the retry.
	s.tr.deferredRetryMu.Lock()
	s.tr.deferredRetries[s.collectionID].Stop()
	delete(s.tr.deferredRetries, s.collectionID)
	s.tr.deferredRetryMu.Unlock()
	s.inspector.EXPECT().isFull().Return(true).Once()
	s.NoError(s.tr.handleSignal(NewCompactionSignal()))
	s.False(pendingRetry())
}

// Admitted candidates whose plans the queue refuses give their tokens back
// and are retried, so a collection-scoped round without a global loop does
// not lose them to a transient enqueue failure.
func (s *CompactionTriggerSuite) TestCollectionSignalRetriesRefundedCandidates() {
	const mb = 1024 * 1024
	pt := paramtable.Get()
	for key, value := range map[string]string{
		pt.DataCoordCfg.EnableAutoCompaction.Key:                   "false",
		pt.DataCoordCfg.IndexBasedCompaction.Key:                   "false",
		pt.DataCoordCfg.CompactionPreAllocateIDExpansionFactor.Key: "1",
		pt.DataCoordCfg.SegmentMaxSize.Key:                         "100",
		pt.DataCoordCfg.SingleCompactionRatioThreshold.Key:         "0",
		pt.DataCoordCfg.SingleCompactionThresholdJitter.Key:        "0",
		// The budget covers all six eligible segments, so nothing is deferred
		// and only the refund can arm the retry.
		pt.DataCoordCfg.SingleCompactionRateLimitTokens.Key:   "10",
		pt.DataCoordCfg.SingleCompactionRateLimitInterval.Key: "60",
	} {
		pt.Save(key, value)
		s.T().Cleanup(func() { pt.Reset(key) })
	}
	resetSingleCompactionAdmitterForTest()
	s.T().Cleanup(resetSingleCompactionAdmitterForTest)
	for _, segment := range s.meta.Segments.GetSegments() {
		updated := segment.Clone()
		updated.Binlogs[0].Binlogs[0].MemorySize = 250 * mb
		updated.Stats = storage.BuildStatsFromFieldBinlogs(updated.GetBinlogs(), updated.GetStatslogs(), updated.GetBm25Statslogs(), updated.GetDeltalogs())
		s.meta.Segments.SetSegment(updated.GetID(), updated)
	}
	s.handler.EXPECT().GetCollection(mock.Anything, s.collectionID).Return(&meta.CollectionInfo{
		ID: s.collectionID,
		Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
			{FieldID: s.vecFieldID, DataType: schemapb.DataType_FloatVector},
		}},
		Properties: []*commonpb.KeyValuePair{{Key: common.CollectionAutoCompactionKey, Value: "true"}},
	}, nil)
	s.tr.allocator = meta.NewMockAllocator(s.T())
	s.inspector.EXPECT().isFull().Return(false)
	s.inspector.EXPECT().getRemainingCapacity().Return(-1)
	s.inspector.EXPECT().EnqueueCompaction(mock.Anything).Return(errors.New("queue refused the plan"))
	pendingRetry := func() bool {
		s.tr.deferredRetryMu.Lock()
		defer s.tr.deferredRetryMu.Unlock()
		_, pending := s.tr.deferredRetries[s.collectionID]
		return pending
	}
	admitter := policy.GetSingleCompactionAdmitter()
	tokens := admitter.TokensForTest

	s.NoError(s.tr.handleSignal(NewCompactionSignal().
		WithCollectionID(s.collectionID).
		WithPartitionID(s.partitionID).
		WithChannel(s.channel)))
	s.Equal(10.0, tokens(), "every admitted candidate that missed the queue gave its token back")
	s.True(pendingRetry(), "the refunded candidates are retried")
}
