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

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

func isIndexedL0Segment(seg *datapb.SegmentInfo) bool {
	return seg != nil &&
		seg.GetState() == commonpb.SegmentState_Flushed &&
		!seg.GetIsImporting() &&
		seg.GetLevel() == datapb.SegmentLevel_L0
}

func isIndexedUnsortedFlushedSegment(seg *datapb.SegmentInfo) bool {
	return seg != nil &&
		seg.GetState() == commonpb.SegmentState_Flushed &&
		seg.GetLevel() != datapb.SegmentLevel_L0 &&
		!seg.GetIsSorted() &&
		!seg.GetIsImporting()
}

func isIndexedL2Segment(seg *datapb.SegmentInfo) bool {
	return seg != nil &&
		seg.GetState() == commonpb.SegmentState_Flushed &&
		!seg.GetIsImporting() &&
		seg.GetLevel() == datapb.SegmentLevel_L2 &&
		!seg.GetIsInvisible()
}

func isIndexedLegacyStorageVersionSegment(seg *datapb.SegmentInfo) bool {
	return seg != nil &&
		seg.GetState() == commonpb.SegmentState_Flushed &&
		!seg.GetIsImporting() &&
		seg.GetLevel() != datapb.SegmentLevel_L0 &&
		seg.GetStorageVersion() != storage.StorageV3
}

// collectionSegIndex tracks a minority subset of segments grouped by collection ID.
// Because expected cardinality is near zero on steady-state clusters, maps stay tiny.
type collectionSegIndex struct {
	byColl map[UniqueID]map[UniqueID]struct{}
}

func (idx *collectionSegIndex) add(collID, segID UniqueID) {
	if idx.byColl == nil {
		idx.byColl = make(map[UniqueID]map[UniqueID]struct{})
	}
	segs := idx.byColl[collID]
	if segs == nil {
		segs = make(map[UniqueID]struct{}, 1)
		idx.byColl[collID] = segs
	}
	segs[segID] = struct{}{}
}

func (idx *collectionSegIndex) remove(collID, segID UniqueID) {
	segs := idx.byColl[collID]
	if segs == nil {
		return
	}
	delete(segs, segID)
	if len(segs) == 0 {
		delete(idx.byColl, collID)
	}
}

func (idx *collectionSegIndex) clear() {
	clear(idx.byColl)
}

func (idx *collectionSegIndex) collectionIDs() []UniqueID {
	if len(idx.byColl) == 0 {
		return nil
	}
	ret := make([]UniqueID, 0, len(idx.byColl))
	for collID := range idx.byColl {
		ret = append(ret, collID)
	}
	return ret
}

func (idx *collectionSegIndex) allSegmentIDs() []UniqueID {
	if len(idx.byColl) == 0 {
		return nil
	}
	total := 0
	for _, segs := range idx.byColl {
		total += len(segs)
	}
	ret := make([]UniqueID, 0, total)
	for _, segs := range idx.byColl {
		for segID := range segs {
			ret = append(ret, segID)
		}
	}
	return ret
}

func (idx *collectionSegIndex) hasCollection(collID UniqueID) bool {
	return len(idx.byColl[collID]) > 0
}

// segmentSecondaryIndexes maintains minority-state segment indexes for
// CompactionTriggerManager policies so steady-state scans are O(|minority|)
// instead of scanning all collections and segments.
//
// Write-path invariant: every segment add, update, or drop MUST go through
// SegmentsInfo write entry points (PublishSegments, ModifyProto, DropSegment)
// or RebuildFromStore after recovery load. Bypassing SegmentsInfo to mutate the
// underlying MetaStore directly skips these hooks and leaves secondary indexes
// inconsistent with MetaStore.
//
// Locking rule: mu is strictly a leaf lock. Writers acquire mu inside
// MetaStore.ApplySegments hooks; readers copy IDs out under RLock and release
// mu before touching MetaStore or dcState.
type segmentSecondaryIndexes struct {
	mu                   sync.RWMutex
	l0                   collectionSegIndex
	unsortedFlushed      collectionSegIndex
	l2                   collectionSegIndex
	legacyStorageVersion collectionSegIndex
}

func (s *segmentSecondaryIndexes) update(oldSeg, newSeg *datapb.SegmentInfo) {
	oldL0, newL0 := isIndexedL0Segment(oldSeg), isIndexedL0Segment(newSeg)
	oldUnsorted, newUnsorted := isIndexedUnsortedFlushedSegment(oldSeg), isIndexedUnsortedFlushedSegment(newSeg)
	oldL2, newL2 := isIndexedL2Segment(oldSeg), isIndexedL2Segment(newSeg)
	oldLegacy, newLegacy := isIndexedLegacyStorageVersionSegment(oldSeg), isIndexedLegacyStorageVersionSegment(newSeg)

	sameColl := oldSeg != nil && newSeg != nil && oldSeg.GetCollectionID() == newSeg.GetCollectionID()
	if oldL0 == newL0 && oldUnsorted == newUnsorted && oldL2 == newL2 && oldLegacy == newLegacy &&
		(sameColl || (!oldL0 && !oldUnsorted && !oldL2 && !oldLegacy)) {
		return
	}

	s.mu.Lock()
	s.applyDiffLocked(oldSeg, newSeg, oldL0, newL0, oldUnsorted, newUnsorted, oldL2, newL2, oldLegacy, newLegacy, sameColl)
	s.mu.Unlock()
}

func (s *segmentSecondaryIndexes) updateBatch(olds, news []*datapb.SegmentInfo) {
	if len(news) == 0 {
		return
	}
	if len(news) == 1 {
		var oldSeg *datapb.SegmentInfo
		if len(olds) > 0 {
			oldSeg = olds[0]
		}
		s.update(oldSeg, news[0])
		return
	}

	// Track last proto per segment ID in case a batch mentions the same segment twice.
	var prevByID map[UniqueID]*datapb.SegmentInfo
	locked := false
	for i, newSeg := range news {
		var oldSeg *datapb.SegmentInfo
		if prevByID != nil {
			if prev, ok := prevByID[newSeg.GetID()]; ok {
				oldSeg = prev
			}
		}
		if oldSeg == nil && i < len(olds) {
			oldSeg = olds[i]
		}
		if prevByID == nil {
			prevByID = make(map[UniqueID]*datapb.SegmentInfo, len(news))
		}
		prevByID[newSeg.GetID()] = newSeg

		oldL0, newL0 := isIndexedL0Segment(oldSeg), isIndexedL0Segment(newSeg)
		oldUnsorted, newUnsorted := isIndexedUnsortedFlushedSegment(oldSeg), isIndexedUnsortedFlushedSegment(newSeg)
		oldL2, newL2 := isIndexedL2Segment(oldSeg), isIndexedL2Segment(newSeg)
		oldLegacy, newLegacy := isIndexedLegacyStorageVersionSegment(oldSeg), isIndexedLegacyStorageVersionSegment(newSeg)
		sameColl := oldSeg != nil && newSeg != nil && oldSeg.GetCollectionID() == newSeg.GetCollectionID()
		if oldL0 == newL0 && oldUnsorted == newUnsorted && oldL2 == newL2 && oldLegacy == newLegacy &&
			(sameColl || (!oldL0 && !oldUnsorted && !oldL2 && !oldLegacy)) {
			continue
		}
		if !locked {
			s.mu.Lock()
			locked = true
		}
		s.applyDiffLocked(oldSeg, newSeg, oldL0, newL0, oldUnsorted, newUnsorted, oldL2, newL2, oldLegacy, newLegacy, sameColl)
	}
	if locked {
		s.mu.Unlock()
	}
}

func (s *segmentSecondaryIndexes) applyDiffLocked(
	oldSeg, newSeg *datapb.SegmentInfo,
	oldL0, newL0 bool,
	oldUnsorted, newUnsorted bool,
	oldL2, newL2 bool,
	oldLegacy, newLegacy bool,
	sameColl bool,
) {
	if oldL0 && (!newL0 || !sameColl) {
		s.l0.remove(oldSeg.GetCollectionID(), oldSeg.GetID())
	}
	if newL0 && (!oldL0 || !sameColl) {
		s.l0.add(newSeg.GetCollectionID(), newSeg.GetID())
	}

	if oldUnsorted && (!newUnsorted || !sameColl) {
		s.unsortedFlushed.remove(oldSeg.GetCollectionID(), oldSeg.GetID())
	}
	if newUnsorted && (!oldUnsorted || !sameColl) {
		s.unsortedFlushed.add(newSeg.GetCollectionID(), newSeg.GetID())
	}

	if oldL2 && (!newL2 || !sameColl) {
		s.l2.remove(oldSeg.GetCollectionID(), oldSeg.GetID())
	}
	if newL2 && (!oldL2 || !sameColl) {
		s.l2.add(newSeg.GetCollectionID(), newSeg.GetID())
	}

	if oldLegacy && (!newLegacy || !sameColl) {
		s.legacyStorageVersion.remove(oldSeg.GetCollectionID(), oldSeg.GetID())
	}
	if newLegacy && (!oldLegacy || !sameColl) {
		s.legacyStorageVersion.add(newSeg.GetCollectionID(), newSeg.GetID())
	}
}

func (s *segmentSecondaryIndexes) rebuild(all map[UniqueID]*datapb.SegmentInfo) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.l0.clear()
	s.unsortedFlushed.clear()
	s.l2.clear()
	s.legacyStorageVersion.clear()
	for _, seg := range all {
		collID := seg.GetCollectionID()
		segID := seg.GetID()
		if isIndexedL0Segment(seg) {
			s.l0.add(collID, segID)
		}
		if isIndexedUnsortedFlushedSegment(seg) {
			s.unsortedFlushed.add(collID, segID)
		}
		if isIndexedL2Segment(seg) {
			s.l2.add(collID, segID)
		}
		if isIndexedLegacyStorageVersionSegment(seg) {
			s.legacyStorageVersion.add(collID, segID)
		}
	}
}

func (s *SegmentsInfo) GetL0SegmentIDs() []UniqueID {
	s.secondaryIndexes.mu.RLock()
	defer s.secondaryIndexes.mu.RUnlock()
	return s.secondaryIndexes.l0.allSegmentIDs()
}

func (s *SegmentsInfo) GetUnsortedFlushedCollectionIDs() []UniqueID {
	s.secondaryIndexes.mu.RLock()
	defer s.secondaryIndexes.mu.RUnlock()
	return s.secondaryIndexes.unsortedFlushed.collectionIDs()
}

func (s *SegmentsInfo) GetL2SegmentCollectionIDs() []UniqueID {
	s.secondaryIndexes.mu.RLock()
	defer s.secondaryIndexes.mu.RUnlock()
	return s.secondaryIndexes.l2.collectionIDs()
}

func (s *SegmentsInfo) GetLegacyStorageVersionCollectionIDs() []UniqueID {
	s.secondaryIndexes.mu.RLock()
	defer s.secondaryIndexes.mu.RUnlock()
	return s.secondaryIndexes.legacyStorageVersion.collectionIDs()
}

func (s *SegmentsInfo) HasUnsortedFlushedSegment(collID UniqueID) bool {
	s.secondaryIndexes.mu.RLock()
	defer s.secondaryIndexes.mu.RUnlock()
	return s.secondaryIndexes.unsortedFlushed.hasCollection(collID)
}

func (s *SegmentsInfo) HasL2Segment(collID UniqueID) bool {
	s.secondaryIndexes.mu.RLock()
	defer s.secondaryIndexes.mu.RUnlock()
	return s.secondaryIndexes.l2.hasCollection(collID)
}

func (s *SegmentsInfo) HasLegacyStorageVersionSegment(collID UniqueID) bool {
	s.secondaryIndexes.mu.RLock()
	defer s.secondaryIndexes.mu.RUnlock()
	return s.secondaryIndexes.legacyStorageVersion.hasCollection(collID)
}
