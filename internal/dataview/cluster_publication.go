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

package dataview

import (
	"slices"
	"sort"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

// ClusterPartition finds a scope in the borrowed snapshot without creating
// its channel or partition. An absent scope cannot authorize first training.
func ClusterPartition(view *viewpb.DataViewOfCollection, scope *clusteringpb.ClusterScope) *viewpb.DataViewOfPartition {
	if view.GetCollectionId() != scope.GetCollectionId() {
		return nil
	}
	for _, shard := range view.GetShards() {
		if shard.GetVchannel() == scope.GetChannel() {
			for _, part := range shard.GetPartitions() {
				if part.GetPartitionId() == scope.GetPartitionId() {
					return part
				}
			}
		}
	}
	return nil
}

func sortClusterDeltas(deltas []*clusteringpb.ClusterDeltaRef) {
	sort.Slice(deltas, func(i, j int) bool {
		fi, fj := deltas[i].GetScope().GetFieldId(), deltas[j].GetScope().GetFieldId()
		if fi != fj {
			return fi < fj
		}
		return deltas[i].GetDeltaId() < deltas[j].GetDeltaId()
	})
}

func findScopeClusterSnapshot(partition *viewpb.DataViewOfPartition, fieldID int64) (*clusteringpb.ClusterSnapshotRef, int, error) {
	currentIndex := -1
	var current *clusteringpb.ClusterSnapshotRef
	for i, ref := range partition.GetClusterStats() {
		if ref.GetScope().GetFieldId() == fieldID {
			if currentIndex >= 0 {
				return nil, -1, merr.WrapErrDataIntegrityMsg("duplicate cluster binding for field %d", fieldID)
			}
			current, currentIndex = ref, i
		}
	}
	return current, currentIndex, nil
}

func applyClusterEvent(view *viewpb.DataViewOfCollection, event ChangeGroupDataViewEvent) error {
	if event.PublishedClusterSnapshot != nil {
		if err := bindClusterSnapshot(view, event.ClusterPlanID, event.ExpectedClusterSnapshot, event.PublishedClusterSnapshot, event.ClusterSourceIDs, event.ConsumedClusterDeltaIDs, event.ClusterClearDeltas); err != nil {
			return err
		}
		return nil
	}
	if event.ClusterTopologyVersion > 0 {
		return appendClusterDelta(view, event)
	}
	return nil
}

func bindClusterSnapshot(
	view *viewpb.DataViewOfCollection,
	planID int64,
	expected, target *clusteringpb.ClusterSnapshotRef,
	parents []int64,
	consumedDeltaIDs []int64,
	clearScopeDeltas bool,
) error {
	scope := target.GetScope()
	partition := ClusterPartition(view, scope)
	isMaintenance := expected != nil && len(consumedDeltaIDs) > 0 && len(parents) == 0
	isCalibration := expected != nil && target.GetVersion() > expected.GetVersion() && len(parents) == 0 && len(partition.GetSegmentIds()) > 0
	if partition == nil || !metautil.MatchesClusterStatsSnapshotPath(target) || (len(parents) == 0 && !isMaintenance && !isCalibration) {
		return merr.WrapErrDataIntegrityMsg("cluster plan %d has no live partition, snapshot, or frozen sources", planID)
	}
	present := make(map[int64]struct{}, len(partition.SegmentIds))
	for _, id := range partition.SegmentIds {
		present[id] = struct{}{}
	}
	for _, id := range parents {
		if _, ok := present[id]; !ok {
			return merr.WrapErrDataIntegrityMsg("cluster plan %d source %d is no longer visible in scope", planID, id)
		}
	}
	current, currentIndex, err := findScopeClusterSnapshot(partition, scope.GetFieldId())
	if err != nil {
		return err
	}
	if !proto.Equal(current, expected) {
		return merr.WrapErrDataIntegrityMsg("cluster plan %d expected snapshot no longer matches its scope", planID)
	}
	ref := proto.Clone(target).(*clusteringpb.ClusterSnapshotRef)
	if currentIndex >= 0 {
		partition.ClusterStats[currentIndex] = ref
	} else {
		partition.ClusterStats = append(partition.ClusterStats, ref)
		sort.Slice(partition.ClusterStats, func(i, j int) bool {
			return partition.ClusterStats[i].GetScope().GetFieldId() < partition.ClusterStats[j].GetScope().GetFieldId()
		})
	}
	if clearScopeDeltas {
		partition.ClusterDeltas = slices.DeleteFunc(partition.ClusterDeltas, func(d *clusteringpb.ClusterDeltaRef) bool {
			return proto.Equal(d.GetScope(), scope)
		})
	} else if len(consumedDeltaIDs) > 0 {
		consumed := make(map[int64]bool, len(consumedDeltaIDs))
		for _, id := range consumedDeltaIDs {
			consumed[id] = false
		}
		kept := partition.ClusterDeltas[:0]
		for _, d := range partition.ClusterDeltas {
			if proto.Equal(d.GetScope(), scope) {
				if _, ok := consumed[d.GetDeltaId()]; ok {
					consumed[d.GetDeltaId()] = true
					continue
				}
			}
			kept = append(kept, d)
		}
		for id, found := range consumed {
			if !found {
				return merr.WrapErrDataIntegrityMsg("cluster maintenance plan %d consumed delta %d is absent from scope", planID, id)
			}
		}
		partition.ClusterDeltas = kept
	}
	return nil
}

func appendClusterDelta(view *viewpb.DataViewOfCollection, event ChangeGroupDataViewEvent) error {
	scope := event.ClusterDeltaScope
	if scope == nil && event.ProducedClusterDelta != nil {
		scope = event.ProducedClusterDelta.GetScope()
	}
	if scope == nil && event.ExpectedClusterSnapshot != nil {
		scope = event.ExpectedClusterSnapshot.GetScope()
	}
	partition := ClusterPartition(view, scope)
	if partition == nil {
		if event.ClusterDeltaAppendOptional {
			return nil
		}
		return merr.WrapErrDataIntegrityMsg("cluster delta plan %d has no live partition", event.ClusterPlanID)
	}
	present := make(map[int64]struct{}, len(partition.SegmentIds))
	for _, id := range partition.SegmentIds {
		present[id] = struct{}{}
	}
	for _, id := range event.ClusterSourceIDs {
		if _, ok := present[id]; !ok {
			return merr.WrapErrDataIntegrityMsg("cluster delta plan %d source %d is no longer visible in scope", event.ClusterPlanID, id)
		}
	}
	current, _, err := findScopeClusterSnapshot(partition, scope.GetFieldId())
	if err != nil {
		return err
	}
	if current == nil || clusterutil.EffectiveRefTopologyVersion(current) != event.ClusterTopologyVersion {
		if event.ClusterDeltaAppendOptional {
			// E.g. an L2 Mix compaction whose deletes belong to a superseded topology epoch:
			// still publish the compacted segments, just drop the stale delta.
			return nil
		}
		return merr.WrapErrDataIntegrityMsg("cluster delta plan %d topology version %d no longer matches scope", event.ClusterPlanID, event.ClusterTopologyVersion)
	}
	delta := event.ProducedClusterDelta
	if delta == nil {
		return nil
	}
	if err := clusterutil.ValidateDeltaRef(delta); err != nil {
		return err
	}
	if !proto.Equal(delta.GetScope(), scope) || delta.GetTopologyVersion() != event.ClusterTopologyVersion {
		return merr.WrapErrDataIntegrityMsg("cluster delta %d mismatches plan %d scope/topology", delta.GetDeltaId(), event.ClusterPlanID)
	}
	for _, existing := range partition.ClusterDeltas {
		if existing.GetDeltaId() == delta.GetDeltaId() && proto.Equal(existing.GetScope(), scope) {
			if !proto.Equal(existing, delta) {
				return merr.WrapErrDataIntegrityMsg("conflicting cluster delta %d already in DataView", delta.GetDeltaId())
			}
			return nil
		}
	}
	partition.ClusterDeltas = append(partition.ClusterDeltas, proto.Clone(delta).(*clusteringpb.ClusterDeltaRef))
	sortClusterDeltas(partition.ClusterDeltas)
	return nil
}

// Recompute consults the coordinator's authoritative schema for DDL retirement.
// A missing segment is never evidence that its partition or field was dropped.
func pruneDroppedClusterScopes(view *viewpb.DataViewOfCollection, live func(*clusteringpb.ClusterScope) bool) {
	if live == nil {
		return
	}
	for _, shard := range view.GetShards() {
		for _, partition := range shard.GetPartitions() {
			partition.ClusterStats = slices.DeleteFunc(partition.ClusterStats, func(ref *clusteringpb.ClusterSnapshotRef) bool {
				return !live(ref.GetScope())
			})
			partition.ClusterDeltas = slices.DeleteFunc(partition.ClusterDeltas, func(ref *clusteringpb.ClusterDeltaRef) bool {
				return !live(ref.GetScope())
			})
		}
	}
}

func clusterChangeAlreadyApplied(base *viewpb.DataViewOfCollection, event ChangeGroupDataViewEvent) (*viewpb.DataViewOfCollection, bool, error) {
	if base == nil {
		return nil, false, nil
	}
	if event.PublishedClusterSnapshot != nil {
		target := event.PublishedClusterSnapshot
		scope := target.GetScope()
		partition := ClusterPartition(base, scope)
		if partition == nil || !metautil.MatchesClusterStatsSnapshotPath(target) {
			return nil, false, nil
		}
		current, _, err := findScopeClusterSnapshot(partition, scope.GetFieldId())
		if err != nil {
			return nil, false, err
		}
		if len(event.ConsumedClusterDeltaIDs) > 0 {
			// Maintenance replay: snapshot is at/past target (same topology) and none of ConsumedDeltaIDs remain.
			if current == nil || current.GetVersion() < target.GetVersion() {
				return nil, false, nil
			}
			if current.GetVersion() == target.GetVersion() && !proto.Equal(current, target) {
				return nil, false, nil
			}
			consumed := make(map[int64]struct{}, len(event.ConsumedClusterDeltaIDs))
			for _, id := range event.ConsumedClusterDeltaIDs {
				consumed[id] = struct{}{}
			}
			for _, d := range partition.GetClusterDeltas() {
				if proto.Equal(d.GetScope(), scope) {
					if _, stillPresent := consumed[d.GetDeltaId()]; stillPresent {
						return nil, false, nil
					}
				}
			}
			return canonicalDataViewClone(base), true, nil
		}
		if !proto.Equal(current, target) {
			return nil, false, nil
		}
		check := canonicalDataViewClone(base)
		if err := rejectMemberSupersededOverlap(event.NewSegments, event.SupersededSegmentIDs); err != nil {
			return nil, false, err
		}
		if err := addSegments(check, event.NewSegments); err != nil {
			return nil, false, err
		}
		if err := removeSegments(check, event.SupersededSegmentIDs); err != nil {
			return nil, false, err
		}
		canonicalizeDataView(check)
		if !dataViewMembershipEqual(base, check) {
			return nil, false, nil
		}
		return check, true, nil
	}
	if event.ClusterTopologyVersion > 0 {
		// DeltaAppend replay: check segment membership already switched (delta may already
		// be present in ClusterDeltas or already consumed by a subsequent Maintenance commit).
		check := canonicalDataViewClone(base)
		if err := rejectMemberSupersededOverlap(event.NewSegments, event.SupersededSegmentIDs); err != nil {
			return nil, false, err
		}
		if err := addSegments(check, event.NewSegments); err != nil {
			return nil, false, err
		}
		if err := removeSegments(check, event.SupersededSegmentIDs); err != nil {
			return nil, false, err
		}
		canonicalizeDataView(check)
		if !dataViewMembershipEqual(base, check) {
			return nil, false, nil
		}
		return check, true, nil
	}
	return nil, false, nil
}
