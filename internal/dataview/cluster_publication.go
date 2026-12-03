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

func bindClusterSnapshot(view *viewpb.DataViewOfCollection, planID int64, expected, target *clusteringpb.ClusterSnapshotRef, parents []int64) error {
	scope := target.GetScope()
	partition := ClusterPartition(view, scope)
	isCalibration := expected != nil && target.GetVersion() > expected.GetVersion() && len(parents) == 0 && len(partition.GetSegmentIds()) > 0
	if partition == nil || !metautil.MatchesClusterStatsSnapshotPath(target) || (len(parents) == 0 && !isCalibration) {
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
	currentIndex := -1
	var current *clusteringpb.ClusterSnapshotRef
	for i, ref := range partition.ClusterStats {
		if ref.GetScope().GetFieldId() == scope.GetFieldId() {
			if currentIndex >= 0 {
				return merr.WrapErrDataIntegrityMsg("duplicate cluster binding for field %d", scope.GetFieldId())
			}
			current, currentIndex = ref, i
		}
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
	target := event.PublishedClusterSnapshot
	if base == nil || target == nil {
		return nil, false, nil
	}
	scope := target.GetScope()
	partition := ClusterPartition(base, scope)
	if partition == nil || !metautil.MatchesClusterStatsSnapshotPath(target) {
		return nil, false, nil
	}
	var current *clusteringpb.ClusterSnapshotRef
	for _, ref := range partition.GetClusterStats() {
		if ref.GetScope().GetFieldId() == scope.GetFieldId() {
			if current != nil {
				return nil, false, merr.WrapErrDataIntegrityMsg("duplicate cluster binding for field %d", scope.GetFieldId())
			}
			current = ref
		}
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
