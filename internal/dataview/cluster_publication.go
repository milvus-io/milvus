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
	"sync"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

// ClusterPartition finds a scope in the borrowed snapshot without creating
// its channel or partition. An absent scope cannot authorize cluster operations.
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

// SnapshotRefToPartitionStats converts an immutable ClusterSnapshotRef into the compact
// PartitionClusterStats representation stored on DataViewOfPartition.
func SnapshotRefToPartitionStats(ref *clusteringpb.ClusterSnapshotRef) (*viewpb.PartitionClusterStats, *clusteringpb.ClusterScope, error) {
	scope := ref.GetScope()
	if !validClusterScope(scope) {
		return nil, nil, merr.WrapErrParameterInvalidMsg("invalid cluster snapshot scope")
	}
	analyzeVer, attemptID, ok := metautil.ParseClusterSnapshotRefAnalyzeAndAttempt(ref)
	if !ok {
		return nil, nil, merr.WrapErrParameterInvalidMsg("invalid cluster snapshot ref path %q", ref.GetPath())
	}
	return &viewpb.PartitionClusterStats{
		FieldId:        scope.GetFieldId(),
		AnalyzeVersion: analyzeVer,
		Version:        ref.GetVersion(),
		AttemptId:      attemptID,
	}, scope, nil
}

// PartitionStatsToSnapshotRef deterministically reconstructs a full ClusterSnapshotRef
// from a compact PartitionClusterStats record and its enclosing DataView coordinates.
func PartitionStatsToSnapshotRef(
	root string,
	collectionID, partitionID int64,
	vchannel string,
	cs *viewpb.PartitionClusterStats,
) *clusteringpb.ClusterSnapshotRef {
	if cs == nil || collectionID <= 0 || partitionID <= 0 || vchannel == "" ||
		cs.GetFieldId() <= 0 || cs.GetAnalyzeVersion() <= 0 || cs.GetVersion() <= 0 ||
		!metautil.ValidClusterAttemptID(cs.GetAttemptId()) {
		return nil
	}
	return &clusteringpb.ClusterSnapshotRef{
		Scope: &clusteringpb.ClusterScope{
			CollectionId: collectionID,
			PartitionId:  partitionID,
			Channel:      vchannel,
			FieldId:      cs.GetFieldId(),
		},
		Version: cs.GetVersion(),
		Path: metautil.BuildClusterStatsSnapshotAttemptPath(
			root,
			collectionID,
			partitionID,
			vchannel,
			cs.GetFieldId(),
			cs.GetAnalyzeVersion(),
			cs.GetVersion(),
			cs.GetAttemptId(),
		),
	}
}

// FindPartitionClusterSnapshotRef resolves the active ClusterSnapshotRef for scope from view.
func FindPartitionClusterSnapshotRef(
	root string,
	view *viewpb.DataViewOfCollection,
	scope *clusteringpb.ClusterScope,
) *clusteringpb.ClusterSnapshotRef {
	part := ClusterPartition(view, scope)
	if part == nil {
		return nil
	}
	for _, cs := range part.GetClusterStats() {
		if cs != nil && cs.GetFieldId() == scope.GetFieldId() {
			return PartitionStatsToSnapshotRef(
				root,
				scope.GetCollectionId(),
				scope.GetPartitionId(),
				scope.GetChannel(),
				cs,
			)
		}
	}
	return nil
}

func findScopeClusterSnapshot(partition *viewpb.DataViewOfPartition, fieldID int64) (*viewpb.PartitionClusterStats, int, error) {
	currentIndex := -1
	var current *viewpb.PartitionClusterStats
	for i, cs := range partition.GetClusterStats() {
		if cs.GetFieldId() == fieldID {
			if currentIndex >= 0 {
				return nil, -1, merr.WrapErrDataIntegrityMsg("duplicate cluster binding for field %d", fieldID)
			}
			current, currentIndex = cs, i
		}
	}
	return current, currentIndex, nil
}

func validClusterScope(scope *clusteringpb.ClusterScope) bool {
	return scope != nil &&
		scope.GetCollectionId() > 0 &&
		scope.GetPartitionId() > 0 &&
		scope.GetChannel() != "" &&
		scope.GetFieldId() > 0
}

// PrepareClusterStatsSnapshot prepares a unified single-version CAS update on DataView.cluster_stats
// under the collection lock without writing to catalog yet, so the caller can commit DataView +
// ClusterDeltaLedger + SegmentChangeGroup in one atomic Etcd transaction before invoking commit():
//   - Initial Analyze (Init) publish: expected == nil, nextRef != nil (inserts initial snapshot stats).
//   - Steady-state single-writer Refresh publish: expected != nil, nextRef != nil (version strictly increases).
//   - Explicit scope removal (DDL): expected != nil, nextRef == nil.
func (m *dataViewManager) PrepareClusterStatsSnapshot(ctx context.Context, expected, nextRef *clusteringpb.ClusterSnapshotRef) (*viewpb.DataViewOfCollection, func(), func(), error) {
	if expected == nil && nextRef == nil {
		return nil, nil, nil, merr.WrapErrParameterInvalidMsg("cluster snapshot CAS requires expected or next ref")
	}
	var (
		scope         *clusteringpb.ClusterScope
		expectedStats *viewpb.PartitionClusterStats
		nextStats     *viewpb.PartitionClusterStats
		err           error
	)
	if nextRef != nil {
		nextStats, scope, err = SnapshotRefToPartitionStats(nextRef)
		if err != nil {
			return nil, nil, nil, err
		}
	}
	if expected != nil {
		var expScope *clusteringpb.ClusterScope
		expectedStats, expScope, err = SnapshotRefToPartitionStats(expected)
		if err != nil {
			return nil, nil, nil, err
		}
		if scope == nil {
			scope = expScope
		} else if !proto.Equal(expScope, scope) {
			return nil, nil, nil, merr.WrapErrDataIntegrityMsg("cluster stats CAS scope mismatch")
		}
		if nextStats != nil && nextStats.GetVersion() <= expectedStats.GetVersion() {
			return nil, nil, nil, merr.WrapErrDataIntegrityMsg("cluster stats CAS version %d not greater than expected %d", nextStats.GetVersion(), expectedStats.GetVersion())
		}
	}
	if m.getState(scope.GetCollectionId()) == nil {
		return nil, nil, nil, merr.WrapErrCollectionNotFound(scope.GetCollectionId())
	}
	state, unlock := m.lockStateForMutation(scope.GetCollectionId())
	if state == nil {
		return nil, nil, nil, merr.WrapErrCollectionNotFound(scope.GetCollectionId())
	}

	base := latestView(state)
	next := canonicalDataViewClone(base)
	if next == nil {
		unlock()
		return nil, nil, nil, merr.WrapErrDataIntegrityMsg("missing DataView for collection %d", scope.GetCollectionId())
	}
	partition := ClusterPartition(next, scope)
	if partition == nil {
		unlock()
		return nil, nil, nil, merr.WrapErrDataIntegrityMsg("missing DataView partition for scope")
	}
	current, idx, err := findScopeClusterSnapshot(partition, scope.GetFieldId())
	if err != nil {
		unlock()
		return nil, nil, nil, err
	}
	if !proto.Equal(current, expectedStats) {
		unlock()
		return nil, nil, nil, merr.WrapErrDataIntegrityMsg("cluster stats CAS conflict: expected version %d, current version %d", expectedStats.GetVersion(), current.GetVersion())
	}
	switch {
	case nextStats == nil:
		if idx >= 0 {
			partition.ClusterStats = slices.Delete(partition.ClusterStats, idx, idx+1)
		}
	case idx >= 0:
		partition.ClusterStats[idx] = nextStats
	default:
		partition.ClusterStats = append(partition.ClusterStats, nextStats)
		sort.Slice(partition.ClusterStats, func(i, j int) bool {
			return partition.ClusterStats[i].GetFieldId() < partition.ClusterStats[j].GetFieldId()
		})
	}
	canonicalizeDataView(next)
	next.DataVersion = nextDataVersion(base, dataViewAdvanceCompact)
	next.MinimumHandoffDataVersion = inheritHandoffMinimumDataVersion(base, next.DataVersion)

	stats := make(map[int64]SegmentStats)
	if baseEntry := state.latest; baseEntry != nil {
		for segID, s := range baseEntry.stats {
			stats[segID] = s
		}
	}

	var once sync.Once
	commit := func() {
		once.Do(func() {
			defer unlock()
			if memErr := m.persistMemoryLockedWithStats(state, next, stats); memErr != nil {
				mlog.Warn(ctx, "failed to update DataView memory after cluster stats CAS",
					mlog.Int64("collectionID", scope.GetCollectionId()),
					mlog.Err(memErr))
			}
		})
	}
	abort := func() {
		once.Do(unlock)
	}
	return next, commit, abort, nil
}

// UpdateClusterStatsSnapshot performs a unified single-version CAS update on DataView.cluster_stats.
func (m *dataViewManager) UpdateClusterStatsSnapshot(ctx context.Context, expected, nextRef *clusteringpb.ClusterSnapshotRef) error {
	next, commit, abort, err := m.PrepareClusterStatsSnapshot(ctx, expected, nextRef)
	if err != nil {
		return err
	}
	if err := m.catalog.Update(ctx, metastore.SaveDataView(next)); err != nil {
		abort()
		return err
	}
	commit()
	return nil
}

// ClearCollectionClusterStats removes all PartitionClusterStats for a collection (used by TruncateCollection / DropSegmentsByTime).
func (m *dataViewManager) ClearCollectionClusterStats(ctx context.Context, collectionID int64) error {
	if collectionID <= 0 {
		return merr.WrapErrParameterInvalidMsg("invalid collection ID %d for ClearCollectionClusterStats", collectionID)
	}
	if m.getState(collectionID) == nil {
		return nil
	}
	state, unlock := m.lockStateForMutation(collectionID)
	if state == nil {
		return nil
	}
	defer unlock()

	base := latestView(state)
	if base == nil {
		return nil
	}
	next := canonicalDataViewClone(base)
	changed := false
	for _, shard := range next.GetShards() {
		for _, part := range shard.GetPartitions() {
			if len(part.GetClusterStats()) > 0 {
				part.ClusterStats = nil
				changed = true
			}
		}
	}
	if !changed {
		return nil
	}
	canonicalizeDataView(next)
	next.DataVersion = nextDataVersion(base, dataViewAdvanceCompact)
	next.MinimumHandoffDataVersion = inheritHandoffMinimumDataVersion(base, next.DataVersion)
	if err := m.catalog.Update(ctx, metastore.SaveDataView(next)); err != nil {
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
	collID := view.GetCollectionId()
	for _, shard := range view.GetShards() {
		ch := shard.GetVchannel()
		for _, partition := range shard.GetPartitions() {
			partID := partition.GetPartitionId()
			partition.ClusterStats = slices.DeleteFunc(partition.ClusterStats, func(cs *viewpb.PartitionClusterStats) bool {
				return cs == nil || !live(&clusteringpb.ClusterScope{
					CollectionId: collID,
					PartitionId:  partID,
					Channel:      ch,
					FieldId:      cs.GetFieldId(),
				})
			})
		}
	}
}
