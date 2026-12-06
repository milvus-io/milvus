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
	"context"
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
		return bindClusterSnapshot(view, event.ClusterPlanID, event.ExpectedClusterSnapshot, event.PublishedClusterSnapshot, event.ClusterSourceIDs)
	}
	if event.ClusterTopologyVersion > 0 {
		return verifyClusterShuffleTopology(view, event)
	}
	return nil
}

// bindClusterSnapshot atomically binds a new topology snapshot (ClusterCompaction: R0 / FullRetrain / future Split&Merge).
func bindClusterSnapshot(
	view *viewpb.DataViewOfCollection,
	planID int64,
	expected, target *clusteringpb.ClusterSnapshotRef,
	parents []int64,
) error {
	scope := target.GetScope()
	partition := ClusterPartition(view, scope)
	if partition == nil || !metautil.MatchesClusterStatsSnapshotPath(target) || len(parents) == 0 {
		return merr.WrapErrDataIntegrityMsg("cluster plan %d has no live partition, snapshot, or sources", planID)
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
	return nil
}

// verifyClusterShuffleTopology validates that a segment-only ClusterShuffleCompaction commit
// still targets the live TopologyVersion (concurrent RefreshStats may have bumped Snapshot.Version).
func verifyClusterShuffleTopology(view *viewpb.DataViewOfCollection, event ChangeGroupDataViewEvent) error {
	scope := event.ClusterScope
	if scope == nil && event.ExpectedClusterSnapshot != nil {
		scope = event.ExpectedClusterSnapshot.GetScope()
	}
	partition := ClusterPartition(view, scope)
	if partition == nil {
		return merr.WrapErrDataIntegrityMsg("cluster shuffle plan %d has no live partition", event.ClusterPlanID)
	}
	present := make(map[int64]struct{}, len(partition.SegmentIds))
	for _, id := range partition.SegmentIds {
		present[id] = struct{}{}
	}
	for _, id := range event.ClusterSourceIDs {
		if _, ok := present[id]; !ok {
			return merr.WrapErrDataIntegrityMsg("cluster shuffle plan %d source %d is no longer visible in scope", event.ClusterPlanID, id)
		}
	}
	current, _, err := findScopeClusterSnapshot(partition, scope.GetFieldId())
	if err != nil {
		return err
	}
	if current == nil || clusterutil.EffectiveRefTopologyVersion(current) != event.ClusterTopologyVersion {
		return merr.WrapErrDataIntegrityMsg("cluster shuffle plan %d topology version %d no longer matches scope", event.ClusterPlanID, event.ClusterTopologyVersion)
	}
	return nil
}

// UpdateClusterStatsSnapshot performs a direct single-field CAS update on DataView.cluster_stats
// for AnalyzeMode_VectorClusterRefresh, bypassing SegmentChangeGroup completely because zero segments change.
func (m *dataViewManager) UpdateClusterStatsSnapshot(ctx context.Context, expected, nextRef *clusteringpb.ClusterSnapshotRef) error {
	if expected == nil || nextRef == nil || !metautil.MatchesClusterStatsSnapshotPath(nextRef) {
		return merr.WrapErrParameterInvalidMsg("invalid cluster snapshot CAS refs")
	}
	scope := nextRef.GetScope()
	if !proto.Equal(expected.GetScope(), scope) {
		return merr.WrapErrDataIntegrityMsg("cluster stats CAS scope mismatch")
	}
	if nextRef.GetVersion() <= expected.GetVersion() {
		return merr.WrapErrDataIntegrityMsg("cluster stats CAS version %d not greater than expected %d", nextRef.GetVersion(), expected.GetVersion())
	}
	if clusterutil.EffectiveRefTopologyVersion(expected) != clusterutil.EffectiveRefTopologyVersion(nextRef) {
		return merr.WrapErrDataIntegrityMsg("RefreshStats cannot change topology version")
	}
	state, unlock := m.lockStateForMutation(scope.GetCollectionId())
	if state == nil {
		return nil
	}
	defer unlock()

	base := latestView(state)
	next := canonicalDataViewClone(base)
	if next == nil {
		return merr.WrapErrDataIntegrityMsg("missing DataView for collection %d", scope.GetCollectionId())
	}
	partition := ClusterPartition(next, scope)
	if partition == nil {
		return merr.WrapErrDataIntegrityMsg("missing DataView partition for scope")
	}
	current, idx, err := findScopeClusterSnapshot(partition, scope.GetFieldId())
	if err != nil {
		return err
	}
	if !proto.Equal(current, expected) {
		return merr.WrapErrDataIntegrityMsg("cluster stats CAS conflict: expected version %d, current version %d", expected.GetVersion(), current.GetVersion())
	}
	partition.ClusterStats[idx] = proto.Clone(nextRef).(*clusteringpb.ClusterSnapshotRef)
	canonicalizeDataView(next)
	next.DataVersion = nextDataVersion(base, dataViewAdvanceCompact)

	if err := m.catalog.SaveDataView(ctx, next); err != nil {
		return err
	}
	stats := make(map[int64]SegmentStats)
	if baseEntry := state.latest; baseEntry != nil {
		for segID, s := range baseEntry.stats {
			stats[segID] = s
		}
	}
	return m.persistMemoryLockedWithStats(state, next, stats)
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
		if !proto.Equal(current, target) {
			return nil, false, nil
		}
	}
	if event.PublishedClusterSnapshot != nil || event.ClusterTopologyVersion > 0 {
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
