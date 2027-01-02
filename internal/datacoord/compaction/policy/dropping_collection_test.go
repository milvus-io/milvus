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

package policy

import (
	"context"
	"testing"

	"github.com/blang/semver/v4"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestSecondaryIndexPoliciesSkipDroppingCollections(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	pt.Save(pt.DataCoordCfg.EnableSortCompaction.Key, "true")
	pt.Save(pt.DataCoordCfg.SegmentPKReadyPolicy.Key, "sorted")
	pt.Save(pt.DataCoordCfg.StorageVersionCompactionEnabled.Key, "true")
	pt.Save(pt.DataCoordCfg.StorageFormatCompactionEnabled.Key, "false")
	pt.Save(pt.DataCoordCfg.StorageVersionCompactionRateLimitTokens.Key, "10")
	pt.Save(pt.CommonCfg.StorageType.Key, "local")
	pt.Save(pt.CommonCfg.UseLoonFFI.Key, "true")
	defer func() {
		pt.Reset(pt.DataCoordCfg.EnableSortCompaction.Key)
		pt.Reset(pt.DataCoordCfg.SegmentPKReadyPolicy.Key)
		pt.Reset(pt.DataCoordCfg.StorageVersionCompactionEnabled.Key)
		pt.Reset(pt.DataCoordCfg.StorageFormatCompactionEnabled.Key)
		pt.Reset(pt.DataCoordCfg.StorageVersionCompactionRateLimitTokens.Key)
		pt.Reset(pt.CommonCfg.StorageType.Key)
		pt.Reset(pt.CommonCfg.UseLoonFFI.Key)
	}()

	schema := &schemapb.CollectionSchema{
		Name: "test_coll",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		},
	}

	store := metacache.NewMetaStore(nil)
	// Collection 1 is Dropping; Collection 2 is Created.
	store.PutCollection(&meta.CollectionInfo{
		ID:     1,
		State:  etcdpb.CollectionState_CollectionDropping,
		Schema: schema,
	})
	store.PutCollection(&meta.CollectionInfo{
		ID:     2,
		State:  etcdpb.CollectionState_CollectionCreated,
		Schema: schema,
	})

	segs := meta.NewSegmentsInfo(store)
	segs.SetSegment(101, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:             101,
		CollectionID:   1,
		PartitionID:    10,
		InsertChannel:  "ch-1",
		State:          commonpb.SegmentState_Flushed,
		Level:          datapb.SegmentLevel_L1,
		IsSorted:       false,
		StorageVersion: storage.StorageV2,
		NumOfRows:      100,
	}))
	segs.SetSegment(201, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:             201,
		CollectionID:   2,
		PartitionID:    20,
		InsertChannel:  "ch-2",
		State:          commonpb.SegmentState_Flushed,
		Level:          datapb.SegmentLevel_L1,
		IsSorted:       false,
		StorageVersion: storage.StorageV2,
		NumOfRows:      100,
	}))

	mt := &meta.Meta{MetaStore: store, Segments: segs}

	t.Run("SingleCompactionPolicy skips CollectionDropping", func(t *testing.T) {
		mockAlloc := allocator.NewMockAllocator(t)
		mockAlloc.EXPECT().AllocID(mock.Anything).Return(int64(1000), nil).Maybe()
		handler := meta.NewNMockHandler(t)
		handler.EXPECT().GetCollection(mock.Anything, int64(2)).Return(mt.GetCollection(2), nil).Maybe()

		p := NewSingleCompactionPolicy(mt, nil, mockAlloc, handler)
		events, err := p.Trigger(context.Background())
		require.NoError(t, err)

		for _, vs := range events {
			for _, v := range vs {
				assert.NotEqual(t, int64(1), v.GetGroupLabel().CollectionID, "dropping collection must not be scheduled")
			}
		}
		assert.NotEmpty(t, events[TriggerTypeSort], "created collection should still be scheduled")
	})

	t.Run("StorageVersionUpgradePolicy skips CollectionDropping", func(t *testing.T) {
		mockAlloc := allocator.NewMockAllocator(t)
		mockAlloc.EXPECT().AllocID(mock.Anything).Return(int64(2000), nil).Maybe()
		handler := meta.NewNMockHandler(t)
		handler.EXPECT().GetCollection(mock.Anything, int64(2)).Return(mt.GetCollection(2), nil).Maybe()
		versionMgr := index.NewMockVersionManager(t)
		versionMgr.EXPECT().GetMinimalSessionVer().Return(semver.MustParse("3.0.0")).Maybe()
		versionMgr.EXPECT().GetMinimalIndexEngineVersion().Return(int32(3)).Maybe()

		p := NewStorageVersionUpgradePolicy(mt, mockAlloc, handler, versionMgr)
		events, err := p.Trigger(context.Background())
		require.NoError(t, err)

		views := events[TriggerTypeStorageVersionUpgrade]
		require.Len(t, views, 1)
		assert.Equal(t, int64(2), views[0].GetGroupLabel().CollectionID, "only created collection should be scheduled")
	})
}
