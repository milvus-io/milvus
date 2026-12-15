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
	if event.ClusterShuffleBaseVersion > 0 {
		return verifyClusterShuffleScope(view, event)
	}
	return nil
}

// verifyClusterShuffleScope validates that a segment-only ClusterShuffleCompaction commit
// has live sources and an active cluster snapshot on the scope. Under the single-version,
// single-writer model, ClusterShuffle NEVER modifies cluster_stats and NEVER aborts
// when concurrent Refresh advances cluster_stats.version (Zero-Abort concurrent writes).
func verifyClusterShuffleScope(view *viewpb.DataViewOfCollection, event ChangeGroupDataViewEvent) error {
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
	if current == nil {
		return merr.WrapErrDataIntegrityMsg("cluster shuffle plan %d scope has no active cluster snapshot", event.ClusterPlanID)
	}
	if event.ClusterShuffleBaseVersion > current.GetVersion() {
		return merr.WrapErrDataIntegrityMsg(
			"cluster shuffle plan %d base snapshot version %d exceeds active version %d",
			event.ClusterPlanID, event.ClusterShuffleBaseVersion, current.GetVersion())
	}
	if event.ExpectedClusterSnapshot != nil {
		expAnalyze, expOK := metautil.ParseClusterSnapshotRefAnalyzeVersion(event.ExpectedClusterSnapshot)
		curAnalyze, curOK := metautil.ParseClusterSnapshotRefAnalyzeVersion(current)
		if expOK && curOK && expAnalyze > 0 && curAnalyze > 0 && expAnalyze != curAnalyze {
			return merr.WrapErrDataIntegrityMsg(
				"cluster shuffle plan %d analyze_version %d superseded by active %d",
				event.ClusterPlanID, expAnalyze, curAnalyze)
		}
	}
	return nil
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
// ClusterDeltaLedger + AnalyzeTask in one atomic Etcd transaction before invoking commit():
//   - Initial Analyze (Init) publish: expected == nil, nextRef != nil (inserts initial snapshot ref).
//   - Steady-state single-writer Refresh publish: expected != nil, nextRef != nil (version strictly increases).
//   - Explicit scope removal (DDL): expected != nil, nextRef == nil.
func (m *dataViewManager) PrepareClusterStatsSnapshot(ctx context.Context, expected, nextRef *clusteringpb.ClusterSnapshotRef) (*viewpb.DataViewOfCollection, func(), func(), error) {
	if expected == nil && nextRef == nil {
		return nil, nil, nil, merr.WrapErrParameterInvalidMsg("cluster snapshot CAS requires expected or next ref")
	}
	var scope *clusteringpb.ClusterScope
	if nextRef != nil {
		if !metautil.MatchesClusterStatsSnapshotPath(nextRef) {
			return nil, nil, nil, merr.WrapErrParameterInvalidMsg("invalid next cluster snapshot ref")
		}
		scope = nextRef.GetScope()
	} else {
		scope = expected.GetScope()
	}
	if !validClusterScope(scope) {
		return nil, nil, nil, merr.WrapErrParameterInvalidMsg("invalid cluster snapshot scope")
	}
	if expected != nil {
		if !proto.Equal(expected.GetScope(), scope) {
			return nil, nil, nil, merr.WrapErrDataIntegrityMsg("cluster stats CAS scope mismatch")
		}
		if nextRef != nil && nextRef.GetVersion() <= expected.GetVersion() {
			return nil, nil, nil, merr.WrapErrDataIntegrityMsg("cluster stats CAS version %d not greater than expected %d", nextRef.GetVersion(), expected.GetVersion())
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
	if !proto.Equal(current, expected) {
		unlock()
		return nil, nil, nil, merr.WrapErrDataIntegrityMsg("cluster stats CAS conflict: expected version %d, current version %d", expected.GetVersion(), current.GetVersion())
	}
	switch {
	case nextRef == nil:
		if idx >= 0 {
			partition.ClusterStats = slices.Delete(partition.ClusterStats, idx, idx+1)
		}
	case idx >= 0:
		partition.ClusterStats[idx] = proto.Clone(nextRef).(*clusteringpb.ClusterSnapshotRef)
	default:
		partition.ClusterStats = append(partition.ClusterStats, proto.Clone(nextRef).(*clusteringpb.ClusterSnapshotRef))
		sort.Slice(partition.ClusterStats, func(i, j int) bool {
			return partition.ClusterStats[i].GetScope().GetFieldId() < partition.ClusterStats[j].GetScope().GetFieldId()
		})
	}
	canonicalizeDataView(next)
	next.DataVersion = nextDataVersion(base, dataViewAdvanceCompact)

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
	if err := m.catalog.SaveDataView(ctx, next); err != nil {
		abort()
		return err
	}
	commit()
	return nil
}

// ClearCollectionClusterStats removes all ClusterSnapshotRefs for a collection (used by TruncateCollection / DropSegmentsByTime).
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

// WithCollectionClusterReconcileLock acquires the per-collection DataView mutation lock (when the
// collection state exists) so callers can reconcile durable DataView and ClusterDeltaLedger state
// in strict global lock order (DataView state.mu -> DeltaLedger commitLocks[scope]), and supplies
// syncPersistedSnapshot(durableView, expected, pub) to advance in-memory DataView state under state.mu.
func (m *dataViewManager) WithCollectionClusterReconcileLock(
	ctx context.Context,
	collectionID int64,
	fn func(syncPersistedSnapshot func(durableView *viewpb.DataViewOfCollection, expected, pub *clusteringpb.ClusterSnapshotRef)),
) {
	noopSync := func(*viewpb.DataViewOfCollection, *clusteringpb.ClusterSnapshotRef, *clusteringpb.ClusterSnapshotRef) {
	}
	if collectionID <= 0 || m.getState(collectionID) == nil {
		fn(noopSync)
		return
	}
	state, unlock := m.lockStateForMutation(collectionID)
	if state == nil {
		fn(noopSync)
		return
	}
	defer unlock()
	fn(func(durableView *viewpb.DataViewOfCollection, expected, pub *clusteringpb.ClusterSnapshotRef) {
		if pub == nil || !validClusterScope(pub.GetScope()) {
			return
		}
		scope := pub.GetScope()
		base := latestView(state)
		if base == nil {
			return
		}
		next := canonicalDataViewClone(base)
		part := ClusterPartition(next, scope)
		if part == nil {
			return
		}
		current, idx, err := findScopeClusterSnapshot(part, scope.GetFieldId())
		if err != nil || proto.Equal(current, pub) || !proto.Equal(current, expected) {
			return
		}
		if idx >= 0 {
			part.ClusterStats[idx] = proto.Clone(pub).(*clusteringpb.ClusterSnapshotRef)
		} else {
			part.ClusterStats = append(part.ClusterStats, proto.Clone(pub).(*clusteringpb.ClusterSnapshotRef))
			sort.Slice(part.ClusterStats, func(i, j int) bool {
				return part.ClusterStats[i].GetScope().GetFieldId() < part.ClusterStats[j].GetScope().GetFieldId()
			})
		}
		canonicalizeDataView(next)
		if durableView != nil && durableView.GetDataVersion() != nil && compareDataVersion(durableView.GetDataVersion(), base.GetDataVersion()) > 0 {
			next.DataVersion = proto.Clone(durableView.GetDataVersion()).(*viewpb.DataVersion)
		} else {
			next.DataVersion = nextDataVersion(base, dataViewAdvanceCompact)
		}
		stats := make(map[int64]SegmentStats)
		if baseEntry := state.latest; baseEntry != nil {
			for segID, s := range baseEntry.stats {
				stats[segID] = s
			}
		}
		if memErr := m.persistMemoryLockedWithStats(state, next, stats); memErr != nil {
			mlog.Warn(ctx, "failed to sync DataView memory during cluster publish reconciliation",
				mlog.Int64("collectionID", collectionID),
				mlog.Err(memErr))
		}
	})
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
	check := canonicalDataViewClone(base)
	if err := rejectMemberSupersededOverlap(event.NewSegments, event.SupersededSegmentIDs); err != nil {
		return nil, false, err
	}
	if err := addSegments(check, event.NewSegments, 0); err != nil {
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
