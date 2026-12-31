// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package gc

import (
	"context"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

func isImportingSegment(seg *meta.SegmentInfo) bool {
	return seg != nil && (seg.GetIsImporting() || seg.GetState() == commonpb.SegmentState_Importing)
}

// Only compaction lineage and objects without a collection ID need a sweep
// snapshot. All attributed deletes recheck the live version indexes.
type retainedSegments struct {
	segments, busy map[int64]struct{}
}

func (gc *GarbageCollector) referencedSegments() retainedSegments {
	if gc.Meta == nil || gc.Meta.DataViewManager == nil {
		return retainedSegments{}
	}
	segments, busy := gc.Meta.DataViewManager.ReferencedSegmentsNonBlocking()
	return retainedSegments{segments, busy}
}

func segmentManifestCurrentVersion(seg *meta.SegmentInfo) (int64, bool) {
	if seg == nil {
		return 0, false
	}
	if seg.GetManifestPath() == "" {
		return 0, true
	}
	_, version, err := packed.UnmarshalManifestPath(seg.GetManifestPath())
	return version, err == nil
}

func (gc *GarbageCollector) dataViewHasLaggingManifest(ctx context.Context, collectionID int64) bool {
	if gc.Meta == nil || gc.Meta.DataViewManager == nil {
		return false
	}
	return gc.Meta.DataViewManager.HasLaggingManifest(collectionID, func(id int64) (int64, bool) {
		return segmentManifestCurrentVersion(gc.Meta.GetSegment(ctx, id))
	})
}

// SegmentMeta advances before DataView. A healthy segment can release retired
// artifacts once its oldest retained revision matches its current manifest.
// A dropped segment cannot publish a retraction, even if versions still match.
func (gc *GarbageCollector) dataViewBlocksManifestGC(ctx context.Context, collectionID, segmentID int64, seg *meta.SegmentInfo) bool {
	if gc.Meta == nil || gc.Meta.DataViewManager == nil {
		return false
	}
	if seg == nil {
		seg = gc.Meta.GetSegment(ctx, segmentID)
	}
	minimum, found, busy := gc.Meta.DataViewManager.MinManifestVersion(collectionID, segmentID)
	if busy || !found {
		return busy
	}
	if !meta.IsSegmentHealthy(seg) {
		return true
	}
	current, ok := segmentManifestCurrentVersion(seg)
	return !ok || minimum != current
}

func (gc *GarbageCollector) dataViewRetainsSegment(collectionID, segmentID int64) bool {
	if gc.Meta == nil || gc.Meta.DataViewManager == nil {
		return false
	}
	if collectionID >= 0 {
		_, found, busy := gc.Meta.DataViewManager.MinManifestVersion(collectionID, segmentID)
		return busy || found
	}
	refs := gc.referencedSegments()
	_, retained := refs.segments[segmentID]
	return retained || len(refs.busy) != 0
}

func (gc *GarbageCollector) blocksSegment(collectionID, segmentID int64) bool {
	sm := gc.Option.SnapshotMeta
	return gc.IsPaused(collectionID) ||
		(sm != nil && sm.IsSegmentGCBlocked(collectionID, segmentID)) ||
		gc.dataViewRetainsSegment(collectionID, segmentID)
}

func (gc *GarbageCollector) dataViewRetainsL0(seg *meta.SegmentInfo) bool {
	if seg.GetLevel() != datapb.SegmentLevel_L0 || !seg.GetCompacted() || gc.Meta == nil || gc.Meta.DataViewManager == nil {
		return false
	}
	floor, ok, busy := gc.Meta.DataViewManager.MinTransformStart(seg.GetCollectionID(), seg.GetInsertChannel())
	if busy {
		return true
	}
	if !ok {
		return !gc.Meta.GetCollection(seg.GetCollectionID()).IsDropped()
	}
	end := meta.SegmentEffectiveDmlTs(seg.SegmentInfo)
	return end == 0 || end > floor
}

func (gc *GarbageCollector) blocksStats(ctx context.Context, seg *meta.SegmentInfo) bool {
	if seg == nil || isImportingSegment(seg) {
		return true
	}
	collectionID, segmentID := seg.GetCollectionID(), seg.GetID()
	sm := gc.Option.SnapshotMeta
	return gc.IsPaused(collectionID) ||
		(sm != nil && sm.IsSegmentGCBlocked(collectionID, segmentID)) ||
		gc.dataViewBlocksManifestGC(ctx, collectionID, segmentID, nil)
}

func (gc *GarbageCollector) blocksBuild(ctx context.Context, collectionID, segmentID, buildID int64) bool {
	sm := gc.Option.SnapshotMeta
	return gc.IsPaused(collectionID) ||
		(sm != nil && sm.IsBuildIDGCBlocked(collectionID, buildID)) ||
		gc.dataViewBlocksManifestGC(ctx, collectionID, segmentID, nil)
}
