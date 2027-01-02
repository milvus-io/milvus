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

func snapshotCollSegIndex(t testing.TB, name string, idx *collectionSegIndex) map[UniqueID]map[UniqueID]struct{} {
	t.Helper()
	out := make(map[UniqueID]map[UniqueID]struct{}, len(idx.byColl))
	for collID, segs := range idx.byColl {
		require.NotEmpty(t, segs, "%s secondary index leaked empty bucket for collection %d", name, collID)
		copied := make(map[UniqueID]struct{}, len(segs))
		for segID := range segs {
			copied[segID] = struct{}{}
		}
		out[collID] = copied
	}
	return out
}

// assertSecondaryIndexesConsistent cross-checks all four minority-state secondary
// indexes against a full scan of s.store.GetAllSegments().
func assertSecondaryIndexesConsistent(t testing.TB, s *SegmentsInfo) {
	t.Helper()

	all := s.store.GetAllSegments()
	wantL0 := make(map[UniqueID]map[UniqueID]struct{})
	wantUnsorted := make(map[UniqueID]map[UniqueID]struct{})
	wantL2 := make(map[UniqueID]map[UniqueID]struct{})
	wantLegacy := make(map[UniqueID]map[UniqueID]struct{})

	addTo := func(m map[UniqueID]map[UniqueID]struct{}, collID, segID UniqueID) {
		segs := m[collID]
		if segs == nil {
			segs = make(map[UniqueID]struct{})
			m[collID] = segs
		}
		segs[segID] = struct{}{}
	}

	var wantL0SegIDs []UniqueID
	for _, seg := range all {
		collID := seg.GetCollectionID()
		segID := seg.GetID()
		if isIndexedL0Segment(seg) {
			addTo(wantL0, collID, segID)
			wantL0SegIDs = append(wantL0SegIDs, segID)
		}
		if isIndexedUnsortedFlushedSegment(seg) {
			addTo(wantUnsorted, collID, segID)
		}
		if isIndexedL2Segment(seg) {
			addTo(wantL2, collID, segID)
		}
		if isIndexedLegacyStorageVersionSegment(seg) {
			addTo(wantLegacy, collID, segID)
		}
	}

	s.secondaryIndexes.mu.RLock()
	gotL0 := snapshotCollSegIndex(t, "l0", &s.secondaryIndexes.l0)
	gotUnsorted := snapshotCollSegIndex(t, "unsortedFlushed", &s.secondaryIndexes.unsortedFlushed)
	gotL2 := snapshotCollSegIndex(t, "l2", &s.secondaryIndexes.l2)
	gotLegacy := snapshotCollSegIndex(t, "legacyStorageVersion", &s.secondaryIndexes.legacyStorageVersion)
	s.secondaryIndexes.mu.RUnlock()

	require.Equal(t, wantL0, gotL0, "l0 secondary index diverged from full segment scan")
	require.Equal(t, wantUnsorted, gotUnsorted, "unsortedFlushed secondary index diverged from full segment scan")
	require.Equal(t, wantL2, gotL2, "l2 secondary index diverged from full segment scan")
	require.Equal(t, wantLegacy, gotLegacy, "legacyStorageVersion secondary index diverged from full segment scan")

	keysOf := func(m map[UniqueID]map[UniqueID]struct{}) []UniqueID {
		keys := make([]UniqueID, 0, len(m))
		for k := range m {
			keys = append(keys, k)
		}
		return keys
	}
	assert.ElementsMatch(t, wantL0SegIDs, s.GetL0SegmentIDs())
	assert.ElementsMatch(t, keysOf(wantUnsorted), s.GetUnsortedFlushedCollectionIDs())
	assert.ElementsMatch(t, keysOf(wantL2), s.GetL2SegmentCollectionIDs())
	assert.ElementsMatch(t, keysOf(wantLegacy), s.GetLegacyStorageVersionCollectionIDs())

	seenColls := make(map[UniqueID]struct{})
	for _, seg := range all {
		seenColls[seg.GetCollectionID()] = struct{}{}
	}
	for collID := range seenColls {
		assert.Equal(t, len(wantUnsorted[collID]) > 0, s.HasUnsortedFlushedSegment(collID))
		assert.Equal(t, len(wantL2[collID]) > 0, s.HasL2Segment(collID))
		assert.Equal(t, len(wantLegacy[collID]) > 0, s.HasLegacyStorageVersionSegment(collID))
	}
}

func TestSegmentsInfoSecondaryIndexesLifecycle(t *testing.T) {
	store := metacache.NewMetaStore(nil)
	segs := NewSegmentsInfo(store)
	assertSecondaryIndexesConsistent(t, segs)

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
	assertSecondaryIndexesConsistent(t, segs)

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
	assertSecondaryIndexesConsistent(t, segs)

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
	assertSecondaryIndexesConsistent(t, segs)

	// 4. ModifyProto / SetLevel to L2 -> enters l2; back to L0 -> leaves l2, enters l0.
	segs.SetLevel(1, datapb.SegmentLevel_L2)
	assert.ElementsMatch(t, []int64{100}, segs.GetL2SegmentCollectionIDs())
	assert.True(t, segs.HasL2Segment(100))
	assert.Empty(t, segs.GetL0SegmentIDs())
	assertSecondaryIndexesConsistent(t, segs)

	segs.SetLevel(1, datapb.SegmentLevel_L0)
	assert.Empty(t, segs.GetL2SegmentCollectionIDs())
	assert.False(t, segs.HasL2Segment(100))
	assert.ElementsMatch(t, []int64{1}, segs.GetL0SegmentIDs())
	assertSecondaryIndexesConsistent(t, segs)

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
	assertSecondaryIndexesConsistent(t, segs)

	segs.ModifyProto(2, func(p *datapb.SegmentInfo) {
		p.IsInvisible = false
	})
	assert.True(t, segs.HasL2Segment(200))
	assertSecondaryIndexesConsistent(t, segs)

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
	assertSecondaryIndexesConsistent(t, segs)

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
	assertSecondaryIndexesConsistent(t, segs)

	// 8. DropSegment removes segment from secondary indexes.
	segs.DropSegment(4)
	assertSecondaryIndexesConsistent(t, segs)
	segs.DropSegment(2)
	assertSecondaryIndexesConsistent(t, segs)
	segs.DropSegment(5)
	assert.Empty(t, segs.GetL0SegmentIDs())
	assert.Empty(t, segs.GetL2SegmentCollectionIDs())
	assert.Empty(t, segs.GetLegacyStorageVersionCollectionIDs())
	assertSecondaryIndexesConsistent(t, segs)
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
	assertSecondaryIndexesConsistent(t, segs)
	// Idempotent second rebuild.
	segs.RebuildFromStore()
	assertSecondaryIndexesConsistent(t, segs)

	assert.ElementsMatch(t, []int64{1}, segs.GetL0SegmentIDs())
	assert.ElementsMatch(t, []int64{20}, segs.GetUnsortedFlushedCollectionIDs())
	assert.ElementsMatch(t, []int64{30}, segs.GetL2SegmentCollectionIDs())
	assert.ElementsMatch(t, []int64{40}, segs.GetLegacyStorageVersionCollectionIDs())
}

func TestSegmentsInfoSecondaryIndexesBatchDuplicateSegmentID(t *testing.T) {
	store := metacache.NewMetaStore(nil)
	segs := NewSegmentsInfo(store)

	// A single PublishSegments batch mentions segment 10 twice: first as L0,
	// then transitioning to flushed unsorted L1 V2.
	segs.PublishSegments([]*SegmentInfo{
		NewSegmentInfo(&datapb.SegmentInfo{
			ID:             10,
			CollectionID:   100,
			State:          commonpb.SegmentState_Flushed,
			Level:          datapb.SegmentLevel_L0,
			StorageVersion: storage.StorageV3,
		}),
		NewSegmentInfo(&datapb.SegmentInfo{
			ID:             10,
			CollectionID:   100,
			State:          commonpb.SegmentState_Flushed,
			Level:          datapb.SegmentLevel_L1,
			IsSorted:       false,
			StorageVersion: storage.StorageV2,
		}),
	})
	assertSecondaryIndexesConsistent(t, segs)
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
			// Leave half the workers with a final minority-state segment so post-race
			// consistency check validates non-empty index state as well.
			if worker%2 == 0 {
				segs.SetSegment(segID, NewSegmentInfo(&datapb.SegmentInfo{
					ID:             segID,
					CollectionID:   collID,
					State:          commonpb.SegmentState_Flushed,
					Level:          datapb.SegmentLevel_L2,
					IsSorted:       false,
					StorageVersion: storage.StorageV2,
				}))
			}
		}(w)
	}
	wg.Wait()

	assertSecondaryIndexesConsistent(t, segs)

	for w := 0; w < workers; w += 2 {
		segs.DropSegment(int64(w*1000 + 1))
	}
	require.Empty(t, segs.GetL0SegmentIDs())
	require.Empty(t, segs.GetUnsortedFlushedCollectionIDs())
	require.Empty(t, segs.GetL2SegmentCollectionIDs())
	require.Empty(t, segs.GetLegacyStorageVersionCollectionIDs())
	assertSecondaryIndexesConsistent(t, segs)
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
	assertSecondaryIndexesConsistent(t, segs)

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
	assertSecondaryIndexesConsistent(t, segs)
}
