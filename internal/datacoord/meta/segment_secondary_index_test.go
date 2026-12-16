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
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

func TestSegmentsInfoSecondaryIndexesLifecycle(t *testing.T) {
	store := metacache.NewMetaStore(nil)
	segs := NewSegmentsInfo(store)

	// 1. Growing segment -> enters none of the 4 flushed minority indexes.
	segs.SetSegment(1, NewSegmentInfo(&datapb.SegmentInfo{
		ID:             1,
		CollectionID:   100,
		State:          commonpb.SegmentState_Growing,
		Level:          datapb.SegmentLevel_L1,
		IsSorted:       false,
		StorageVersion: storage.StorageV2,
	}))
	assert.Empty(t, segs.GetL0SegmentIDs())
	assert.Empty(t, segs.GetUnsortedFlushedCollectionIDs())
	assert.Empty(t, segs.GetL2SegmentCollectionIDs())
	assert.Empty(t, segs.GetLegacyStorageVersionCollectionIDs())

	// 2. Growing -> Flushed (unsorted, V2, L1) -> enters unsortedFlushed and legacyStorageVersion.
	segs.SetSegment(1, NewSegmentInfo(&datapb.SegmentInfo{
		ID:             1,
		CollectionID:   100,
		State:          commonpb.SegmentState_Flushed,
		Level:          datapb.SegmentLevel_L1,
		IsSorted:       false,
		StorageVersion: storage.StorageV2,
	}))
	assert.Empty(t, segs.GetL0SegmentIDs())
	assert.ElementsMatch(t, []int64{100}, segs.GetUnsortedFlushedCollectionIDs())
	assert.True(t, segs.HasUnsortedFlushedSegment(100))
	assert.Empty(t, segs.GetL2SegmentCollectionIDs())
	assert.ElementsMatch(t, []int64{100}, segs.GetLegacyStorageVersionCollectionIDs())
	assert.True(t, segs.HasLegacyStorageVersionSegment(100))

	// 3. Sorted + V3 upgrade -> leaves both unsortedFlushed and legacyStorageVersion.
	segs.SetSegment(1, NewSegmentInfo(&datapb.SegmentInfo{
		ID:             1,
		CollectionID:   100,
		State:          commonpb.SegmentState_Flushed,
		Level:          datapb.SegmentLevel_L1,
		IsSorted:       true,
		StorageVersion: storage.StorageV3,
	}))
	assert.Empty(t, segs.GetUnsortedFlushedCollectionIDs())
	assert.False(t, segs.HasUnsortedFlushedSegment(100))
	assert.Empty(t, segs.GetLegacyStorageVersionCollectionIDs())
	assert.False(t, segs.HasLegacyStorageVersionSegment(100))

	// 4. ModifyProto / SetLevel to L2 -> enters l2; back to L0 -> leaves l2, enters l0.
	segs.SetLevel(1, datapb.SegmentLevel_L2)
	assert.ElementsMatch(t, []int64{100}, segs.GetL2SegmentCollectionIDs())
	assert.True(t, segs.HasL2Segment(100))
	assert.Empty(t, segs.GetL0SegmentIDs())

	segs.SetLevel(1, datapb.SegmentLevel_L0)
	assert.Empty(t, segs.GetL2SegmentCollectionIDs())
	assert.False(t, segs.HasL2Segment(100))
	assert.ElementsMatch(t, []int64{1}, segs.GetL0SegmentIDs())

	// 5. L2 invisible segment must not enter l2 until made visible.
	segs.SetSegment(2, NewSegmentInfo(&datapb.SegmentInfo{
		ID:             2,
		CollectionID:   200,
		State:          commonpb.SegmentState_Flushed,
		Level:          datapb.SegmentLevel_L2,
		IsSorted:       true,
		IsInvisible:    true,
		StorageVersion: storage.StorageV3,
	}))
	assert.False(t, segs.HasL2Segment(200))

	segs.ModifyProto(2, func(p *datapb.SegmentInfo) {
		p.IsInvisible = false
	})
	assert.True(t, segs.HasL2Segment(200))

	// 6. Importing segment enters none of the minority indexes.
	segs.SetSegment(3, NewSegmentInfo(&datapb.SegmentInfo{
		ID:             3,
		CollectionID:   300,
		State:          commonpb.SegmentState_Flushed,
		Level:          datapb.SegmentLevel_L0,
		IsImporting:    true,
		StorageVersion: storage.StorageV2,
	}))
	assert.ElementsMatch(t, []int64{1}, segs.GetL0SegmentIDs())
	assert.Empty(t, segs.GetLegacyStorageVersionCollectionIDs())

	// 7. PublishSegments batch transition: drop seg 1 (L0) and add seg 4 (L0) & seg 5 (V1).
	segs.PublishSegments([]*SegmentInfo{
		NewSegmentInfo(&datapb.SegmentInfo{
			ID:             1,
			CollectionID:   100,
			State:          commonpb.SegmentState_Dropped,
			Level:          datapb.SegmentLevel_L0,
			StorageVersion: storage.StorageV3,
		}),
		NewSegmentInfo(&datapb.SegmentInfo{
			ID:             4,
			CollectionID:   400,
			State:          commonpb.SegmentState_Flushed,
			Level:          datapb.SegmentLevel_L0,
			StorageVersion: storage.StorageV3,
		}),
		NewSegmentInfo(&datapb.SegmentInfo{
			ID:             5,
			CollectionID:   500,
			State:          commonpb.SegmentState_Flushed,
			Level:          datapb.SegmentLevel_L1,
			IsSorted:       true,
			StorageVersion: storage.StorageV1,
		}),
	})
	assert.ElementsMatch(t, []int64{4}, segs.GetL0SegmentIDs())
	assert.ElementsMatch(t, []int64{500}, segs.GetLegacyStorageVersionCollectionIDs())

	// 8. DropSegment removes segment from secondary indexes.
	segs.DropSegment(4)
	segs.DropSegment(2)
	segs.DropSegment(5)
	assert.Empty(t, segs.GetL0SegmentIDs())
	assert.Empty(t, segs.GetL2SegmentCollectionIDs())
	assert.Empty(t, segs.GetLegacyStorageVersionCollectionIDs())
}

func TestSegmentsInfoSecondaryIndexesRebuildFromStore(t *testing.T) {
	store := metacache.NewMetaStore(nil)
	store.LoadSegments([]*datapb.SegmentInfo{
		{ID: 1, CollectionID: 10, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L0, StorageVersion: storage.StorageV3},
		{ID: 2, CollectionID: 20, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, IsSorted: false, StorageVersion: storage.StorageV3},
		{ID: 3, CollectionID: 30, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L2, IsSorted: true, StorageVersion: storage.StorageV3},
		{ID: 4, CollectionID: 40, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, IsSorted: true, StorageVersion: storage.StorageV2},
		{ID: 5, CollectionID: 50, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, IsSorted: true, StorageVersion: storage.StorageV3},
		{ID: 6, CollectionID: 60, State: commonpb.SegmentState_Dropped, Level: datapb.SegmentLevel_L0, StorageVersion: storage.StorageV2},
	})

	segs := NewSegmentsInfo(store)
	segs.RebuildFromStore()
	// Idempotent second rebuild.
	segs.RebuildFromStore()

	assert.ElementsMatch(t, []int64{1}, segs.GetL0SegmentIDs())
	assert.ElementsMatch(t, []int64{20}, segs.GetUnsortedFlushedCollectionIDs())
	assert.ElementsMatch(t, []int64{30}, segs.GetL2SegmentCollectionIDs())
	assert.ElementsMatch(t, []int64{40}, segs.GetLegacyStorageVersionCollectionIDs())
}

func TestSegmentsInfoSecondaryIndexesConcurrentRace(t *testing.T) {
	store := metacache.NewMetaStore(nil)
	segs := NewSegmentsInfo(store)
	m := &Meta{MetaStore: store, Segments: segs}

	const workers = 8
	const opsPerWorker = 100
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			collID := int64(worker + 1)
			segID := int64(worker*1000 + 1)
			for i := 0; i < opsPerWorker; i++ {
				segs.SetSegment(segID, NewSegmentInfo(&datapb.SegmentInfo{
					ID:             segID,
					CollectionID:   collID,
					State:          commonpb.SegmentState_Flushed,
					Level:          datapb.SegmentLevel_L0,
					StorageVersion: storage.StorageV2,
				}))
				_ = m.GetCompactableSegmentGroupByCollection()
				_ = m.HasCompactableSegment(collID)
				segs.SetLevel(segID, datapb.SegmentLevel_L2)
				_ = segs.GetL2SegmentCollectionIDs()
				segs.SetSegment(segID, NewSegmentInfo(&datapb.SegmentInfo{
					ID:             segID,
					CollectionID:   collID,
					State:          commonpb.SegmentState_Flushed,
					Level:          datapb.SegmentLevel_L1,
					IsSorted:       true,
					StorageVersion: storage.StorageV3,
				}))
				_ = segs.GetUnsortedFlushedCollectionIDs()
				_ = segs.GetLegacyStorageVersionCollectionIDs()
				segs.DropSegment(segID)
			}
		}(w)
	}
	wg.Wait()

	require.Empty(t, segs.GetL0SegmentIDs())
	require.Empty(t, segs.GetUnsortedFlushedCollectionIDs())
	require.Empty(t, segs.GetL2SegmentCollectionIDs())
	require.Empty(t, segs.GetLegacyStorageVersionCollectionIDs())
}

func TestSegmentsInfoSecondaryIndexNonV3StorageVersion(t *testing.T) {
	store := metacache.NewMetaStore(nil)
	segs := NewSegmentsInfo(store)

	// StorageVersion > StorageV3 (e.g. StorageV3+1) must match != StorageV3 just like StorageVersionUpgradePolicy.
	segs.SetSegment(1, NewSegmentInfo(&datapb.SegmentInfo{
		ID:             1,
		CollectionID:   10,
		State:          commonpb.SegmentState_Flushed,
		Level:          datapb.SegmentLevel_L1,
		IsSorted:       true,
		StorageVersion: storage.StorageV3 + 1,
	}))
	assert.Equal(t, []int64{10}, segs.GetLegacyStorageVersionCollectionIDs())

	// Transition to exact StorageV3 removes it from the index.
	segs.SetSegment(1, NewSegmentInfo(&datapb.SegmentInfo{
		ID:             1,
		CollectionID:   10,
		State:          commonpb.SegmentState_Flushed,
		Level:          datapb.SegmentLevel_L1,
		IsSorted:       true,
		StorageVersion: storage.StorageV3,
	}))
	assert.Empty(t, segs.GetLegacyStorageVersionCollectionIDs())
}
