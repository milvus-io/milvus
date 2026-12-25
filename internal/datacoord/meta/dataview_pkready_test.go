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

package meta

import (
	"context"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	dataviewpkg "github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

// TestLoadableProjectionHonorsPKReadyPolicy verifies that the DataView
// recovery frontier applies the collection-level PK-ready policy through
// segmentReadiness.PKLookupReady instead of the raw sort-compaction switch
// (review #56178: the dataview gate must not diverge from segment change
// staging). An unsorted compaction output is published only when the policy
// leaves the gate off; under a gating policy it stays behind its ready
// ancestor (the retired parent, admitted by the previous snapshot).
func TestLoadableProjectionHonorsPKReadyPolicy(t *testing.T) {
	previous := Params.DataCoordCfg.SegmentChangeEnabled.SwapTempValue("false")
	t.Cleanup(func() { Params.DataCoordCfg.SegmentChangeEnabled.SwapTempValue(previous) })
	ctx := context.Background()

	schema := &schemapb.CollectionSchema{
		Name: "pkready",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 1, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		},
	}
	newMeta := func(t *testing.T) *Meta {
		catalog := datacoord.NewCatalog(NewMetaMemoryKV(), "")
		metaStore := metacache.NewMetaStore(nil)
		metaStore.PutCollection(&CollectionInfo{ID: 100, Schema: schema})
		segments := NewSegmentsInfo(metaStore)
		// Retired parent (dropped, compacted) is the current published view and
		// is admitted by the previous snapshot.
		segments.SetSegment(1, NewSegmentInfo(&datapb.SegmentInfo{
			ID: 1, CollectionID: 100, PartitionID: 10, InsertChannel: "ch-1",
			State: commonpb.SegmentState_Dropped, Level: datapb.SegmentLevel_L1, Compacted: true,
			NumOfRows: 100,
			Binlogs:   []*datapb.FieldBinlog{{FieldID: 1, Binlogs: []*datapb.Binlog{{LogID: 1}}}},
		}))
		// Unsorted compaction output of segment 1.
		segments.SetSegment(2, NewSegmentInfo(&datapb.SegmentInfo{
			ID: 2, CollectionID: 100, PartitionID: 10, InsertChannel: "ch-1",
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1,
			NumOfRows: 100, CompactionFrom: []int64{1},
			Binlogs: []*datapb.FieldBinlog{{FieldID: 1, Binlogs: []*datapb.Binlog{{LogID: 2}}}},
		}))
		manager := dataviewpkg.NewManager(catalog, nil)
		_, err := manager.OnCreateCollection(ctx, dataviewpkg.CreateCollectionDataViewEvent{
			CollectionID: 100, SchemaVersion: 1, VChannels: []string{"ch-1"},
		})
		require.NoError(t, err)
		return &Meta{Ctx: ctx, Catalog: catalog, MetaStore: metaStore, Segments: segments, DataViewManager: manager}
	}

	snapshot := &viewpb.DataViewOfCollection{Shards: []*viewpb.DataViewOfShard{{
		Vchannel: "ch-1",
		Partitions: []*viewpb.DataViewOfPartition{{
			PartitionId: 10,
			SegmentIds:  []int64{1},
		}},
	}}}
	projection := func(t *testing.T, m *Meta) []int64 {
		loadable, err := m.LoadableProjection(ctx, 100, snapshot)
		require.NoError(t, err)
		ids := make([]int64, 0, len(loadable))
		for _, segment := range loadable {
			ids = append(ids, segment.SegmentID)
		}
		slices.Sort(ids)
		return ids
	}

	t.Run("policy none publishes unsorted output", func(t *testing.T) {
		Params.Save(Params.DataCoordCfg.SegmentPKReadyPolicy.Key, "none")
		defer Params.Reset(Params.DataCoordCfg.SegmentPKReadyPolicy.Key)
		// The gate is off: the unsorted compaction output replaces the parent
		// even though the raw sort-compaction switch would have held it.
		require.Equal(t, []int64{2}, projection(t, newMeta(t)))
	})

	t.Run("policy sorted holds unsorted output behind ready ancestor", func(t *testing.T) {
		Params.Save(Params.DataCoordCfg.SegmentPKReadyPolicy.Key, "sorted")
		defer Params.Reset(Params.DataCoordCfg.SegmentPKReadyPolicy.Key)
		// The output is not PK-ready; the frontier falls back to the ready
		// admitted parent, so the DataView keeps its published view.
		require.Equal(t, []int64{1}, projection(t, newMeta(t)))
	})
}

type failedPKIndexCatalog struct {
	SegmentIndexCatalog
	indexes []*model.Index
}

func (c *failedPKIndexCatalog) HasIndex(int64) bool { return len(c.indexes) > 0 }

func (c *failedPKIndexCatalog) GetIndexesForCollection(int64, string) []*model.Index {
	return c.indexes
}

func (c *failedPKIndexCatalog) GetSegmentIndexState(_, _, indexID int64) *indexpb.SegmentIndexState {
	for _, idx := range c.indexes {
		if idx.IndexID == indexID {
			return &indexpb.SegmentIndexState{State: idx.State}
		}
	}
	return &indexpb.SegmentIndexState{State: commonpb.IndexState_Unissued}
}

// TestLoadableProjectionSkipsNonPerSegmentPKIndex verifies that a Failed
// KV primary key index (which is not built per segment) does not block compaction
// results from entering the DataView.
func TestLoadableProjectionSkipsNonPerSegmentPKIndex(t *testing.T) {
	previous := Params.DataCoordCfg.SegmentChangeEnabled.SwapTempValue("false")
	t.Cleanup(func() { Params.DataCoordCfg.SegmentChangeEnabled.SwapTempValue(previous) })
	Params.Save(Params.DataCoordCfg.SegmentPKReadyPolicy.Key, "none")
	t.Cleanup(func() { Params.Reset(Params.DataCoordCfg.SegmentPKReadyPolicy.Key) })

	ctx := context.Background()
	schema := &schemapb.CollectionSchema{
		Name: "pk_compaction",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 1, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		},
	}
	catalog := datacoord.NewCatalog(NewMetaMemoryKV(), "")
	metaStore := metacache.NewMetaStore(nil)
	metaStore.PutCollection(&CollectionInfo{ID: 100, Schema: schema})
	segments := NewSegmentsInfo(metaStore)
	segments.SetSegment(1, NewSegmentInfo(&datapb.SegmentInfo{
		ID: 1, CollectionID: 100, PartitionID: 10, InsertChannel: "ch-1",
		State: commonpb.SegmentState_Dropped, Level: datapb.SegmentLevel_L1, Compacted: true,
		NumOfRows: 100,
		Binlogs:   []*datapb.FieldBinlog{{FieldID: 1, Binlogs: []*datapb.Binlog{{LogID: 1}}}},
	}))
	segments.SetSegment(2, NewSegmentInfo(&datapb.SegmentInfo{
		ID: 2, CollectionID: 100, PartitionID: 10, InsertChannel: "ch-1",
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1,
		NumOfRows: 100, CompactionFrom: []int64{1},
		Binlogs: []*datapb.FieldBinlog{{FieldID: 1, Binlogs: []*datapb.Binlog{{LogID: 2}}}},
	}))
	manager := dataviewpkg.NewManager(catalog, nil)
	_, err := manager.OnCreateCollection(ctx, dataviewpkg.CreateCollectionDataViewEvent{
		CollectionID: 100, SchemaVersion: 1, VChannels: []string{"ch-1"},
	})
	require.NoError(t, err)

	m := &Meta{
		Ctx:             ctx,
		Catalog:         catalog,
		MetaStore:       metaStore,
		Segments:        segments,
		DataViewManager: manager,
		IndexCatalog: &failedPKIndexCatalog{
			indexes: []*model.Index{{
				CollectionID: 100,
				FieldID:      1,
				IndexID:      900,
				IndexName:    "pk_idx",
				IndexParams: []*commonpb.KeyValuePair{
					{Key: common.IndexTypeKey, Value: common.KVIndexType},
					{Key: common.IndexUniqueKey, Value: "true"},
				},
				State: commonpb.IndexState_Failed,
			}},
		},
	}
	snapshot := &viewpb.DataViewOfCollection{Shards: []*viewpb.DataViewOfShard{{
		Vchannel: "ch-1",
		Partitions: []*viewpb.DataViewOfPartition{{
			PartitionId: 10,
			SegmentIds:  []int64{1},
		}},
	}}}
	loadable, err := m.LoadableProjection(ctx, 100, snapshot)
	require.NoError(t, err)
	require.Len(t, loadable, 1)
	require.Equal(t, int64(2), loadable[0].SegmentID)
}
