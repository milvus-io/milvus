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

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/util/indexparamcheck"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// LoadableProjection resolves the recovery frontier before publishing it. The
// previous immutable snapshot is borrowed under the DataView collection lock;
// it establishes admission, so later index DDL cannot roll a published segment
// back to its ancestors. Neither this function nor its predicates reenter the
// DataView manager. SegmentMeta is snapshotted before index reads.
func (m *Meta) LoadableProjection(ctx context.Context, collectionID int64, previous *viewpb.DataViewOfCollection) ([]dataview.LoadableSegment, error) {
	segments, _, err := m.LoadableProjectionWithGlobalStats(ctx, collectionID, previous)
	return segments, err
}

// LoadableProjectionWithGlobalStats freezes heads at the same publication boundary as
// the logical membership; index-ready ancestors only change physical placement.
func (m *Meta) LoadableProjectionWithGlobalStats(ctx context.Context, collectionID int64, previous *viewpb.DataViewOfCollection) ([]dataview.LoadableSegment, []*viewpb.GlobalStatsInfo, error) {
	admitted := typeutil.NewUniqueSet()
	for _, shard := range previous.GetShards() {
		for _, partition := range shard.GetPartitions() {
			admitted.Insert(partition.GetSegmentIds()...)
		}
	}
	// Group publication takes groupMu before installing the segment and Global heads.
	m.groupMu.RLock()
	unlock := m.globalStats.lockSnapshot(collectionID)
	protos := m.Segments.store.GetSegments(collectionID)
	staged := m.stagedInSnapshotLocked(collectionID, protos)
	m.groupMu.RUnlock()
	// Assemble the wrappers and compute coverage outside the shared group lock.
	segments := make([]*SegmentInfo, 0, len(protos))
	for id, p := range protos {
		if staged.Contain(id) {
			continue
		}
		segments = append(segments, m.Segments.assemble(p, m.Segments.dcStateOf(id)))
	}
	globals := m.globalStatsSnapshotLocked(collectionID, func() []*SegmentInfo { return segments }, nil, nil)
	unlock()
	valid := make(map[int64]*SegmentInfo, len(segments))
	flushed, dropped := typeutil.NewUniqueSet(), typeutil.NewUniqueSet()
	for _, segment := range segments {
		if segment.GetLevel() == datapb.SegmentLevel_L0 || segment.GetIsImporting() || segment.GetIsFake() ||
			(len(segment.GetBinlogs()) == 0 && segment.GetManifestPath() == "") {
			continue
		}
		if !IsFlushState(segment.GetState()) && segment.GetState() != commonpb.SegmentState_Dropped {
			continue
		}
		// A flush may publish an awaiting-sort input with IsInvisible set. It is
		// a valid fallback until the sort output is ready; an unpublished import
		// or clustering intermediate is not.
		if segment.GetIsInvisible() && (admitted.Contain(segment.GetID()) || segment.GetSealedAtDataVersion() != nil) {
			segment = segment.Clone()
			segment.IsInvisible = false
		}
		valid[segment.GetID()] = segment
		if segment.GetIsInvisible() {
			continue
		}
		if segment.GetState() == commonpb.SegmentState_Dropped {
			dropped.Insert(segment.GetID())
		} else {
			flushed.Insert(segment.GetID())
		}
	}

	var indexes []*model.Index
	if m.IndexCatalog != nil {
		// Let the state check distinguish confirmed flat from a cold schema.
		indexes = m.IndexCatalog.GetIndexesForCollection(collectionID, "")
	}
	collection := m.GetCollection(collectionID)
	// PK-lookup term: the same collection-level PK-ready policy as segment
	// change staging (design §5.3) — not the raw sort-compaction switch. A nil
	// predicate (unknown or schema-less collection) leaves the gate off.
	readiness := m.PrepareReadiness(collection)
	ready := make(map[int64]bool)
	isReady := func(id int64) bool {
		if complete, ok := ready[id]; ok {
			return complete
		}
		segment := valid[id]
		if segment == nil {
			return false
		}
		if admitted.Contain(id) || len(segment.GetCompactionFrom()) == 0 {
			ready[id] = true // Ordinary Flush keeps its existing publication contract.
			return true
		}
		if readiness != nil && !readiness.PKLookupReady(segment) {
			ready[id] = false
			return false
		}
		for _, index := range indexes {
			if !indexparamcheck.IsSegmentLevelIndex(common.GetIndexType(index.IndexParams)) {
				continue
			}
			// Check IDs, not just fields: scalar and multiple JSON-path indexes all
			// participate. Small/no-training builds are Finished by the scheduler.
			if m.IndexCatalog.GetSegmentIndexState(collectionID, id, index.IndexID).GetState() != commonpb.IndexState_Finished {
				ready[id] = false
				return false
			}
		}
		ready[id] = true
		return true
	}

	// A chain may contain unindexed, unsorted intermediates. They may be
	// traversed, but never selected: every branch must reach a complete ready
	// ancestor frontier. Memoization bounds ancestry traversal to the DAG size.
	fallback := make(map[int64]bool, len(valid))
	visiting := typeutil.NewUniqueSet()
	var canFallback func(int64) bool
	canFallback = func(id int64) bool {
		if result, ok := fallback[id]; ok {
			return result
		}
		segment := valid[id]
		if segment == nil || segment.GetIsInvisible() || visiting.Contain(id) ||
			(segment.GetState() == commonpb.SegmentState_Dropped && !segment.GetCompacted()) {
			return false
		}
		if isReady(id) {
			fallback[id] = true
			return true
		}
		visiting.Insert(id)
		complete := len(segment.GetCompactionFrom()) > 0
		for _, parent := range segment.GetCompactionFrom() {
			if !canFallback(parent) {
				complete = false
				break
			}
		}
		visiting.Remove(id)
		fallback[id] = complete
		return complete
	}
	selected, _ := RetrieveSegment(valid, flushed, dropped, isReady, canFallback)
	result := make([]dataview.LoadableSegment, 0, len(selected))
	for id := range selected {
		if !isReady(id) {
			// Never publish a partial result or expose an unready leaf when ancestry
			// is unavailable. The manager retains its last complete snapshot.
			return nil, nil, merr.WrapErrServiceNotReadyMsg("compaction segment %d is not ready and has no complete ready ancestor frontier", id)
		}
		segment, err := loadableSegmentOf(valid[id])
		if err != nil {
			return nil, nil, err
		}
		result = append(result, segment)
	}
	return result, globals, nil
}

// Snapshot only the staged IDs in the selected collection or channel.
func (m *Meta) stagedInSnapshotLocked(collectionID int64, segments map[int64]*datapb.SegmentInfo) typeutil.UniqueSet {
	if len(m.stagedSegmentToGroup) == 0 {
		return nil
	}
	staged := typeutil.NewUniqueSet()
	for id := range segments {
		if m.hasStagedSegmentLocked(collectionID, id) {
			staged.Insert(id)
		}
	}
	return staged
}

func (m *Meta) unstagedProjectionSegments(collectionID int64) []*SegmentInfo {
	// Snapshot segments first: if a group commits between the two reads, this
	// snapshot still has its live parents. Reading group state first could
	// exclude the new members from a snapshot whose parents are already retired.
	segments := m.Segments.GetSegmentsBySelector(WithCollection(collectionID))
	m.groupMu.RLock()
	defer m.groupMu.RUnlock()
	return m.filterStagedSegmentsLocked(collectionID, segments)
}

func (m *Meta) filterStagedSegmentsLocked(collectionID int64, segments []*SegmentInfo) []*SegmentInfo {
	return slices.DeleteFunc(segments, func(segment *SegmentInfo) bool {
		return m.hasStagedSegmentLocked(collectionID, segment.GetID())
	})
}
