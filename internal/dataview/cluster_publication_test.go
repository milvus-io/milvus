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
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestUnifiedSnapshotCASAndZeroAbortShuffle(t *testing.T) {
	ctx := t.Context()
	m, _ := newTestManager()
	_, err := m.OnCreateCollection(ctx, CreateCollectionDataViewEvent{CollectionID: 1, VChannels: []string{"ch"}})
	require.NoError(t, err)
	flushAndCommit(t, m, FlushDataViewEvent{CollectionID: 1, Segments: []LoadableSegment{segment(8, "ch", 2), segment(9, "ch", 2)}})

	scope := &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, Channel: "ch", FieldId: 100}
	v3 := &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 3, Path: "files/cluster_snapshot/1/2/ch/100/1/3-a1/snapshot"}

	// Reject legacy 6-level snapshot path missing <analyze_version>.
	bad6Level := &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 3, Path: "files/cluster_snapshot/1/2/ch/100/3-a1/snapshot"}
	require.ErrorIs(t, m.UpdateClusterStatsSnapshot(ctx, nil, bad6Level), merr.ErrParameterInvalid)

	// 1. Initial Analyze (Init) binds snapshot v3 (expected == nil -> v3) without touching segments.
	require.NoError(t, m.UpdateClusterStatsSnapshot(ctx, nil, v3))
	require.ErrorIs(t, m.UpdateClusterStatsSnapshot(ctx, nil, v3), merr.ErrDataIntegrity)

	// 2. Single-writer Refresh advances v3 -> v4 -> v5 cleanly via CAS.
	v4 := &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 4, Path: "files/cluster_snapshot/1/2/ch/100/1/4-a2/snapshot"}
	require.NoError(t, m.UpdateClusterStatsSnapshot(ctx, v3, v4))
	require.ErrorIs(t, m.UpdateClusterStatsSnapshot(ctx, v3, v4), merr.ErrDataIntegrity)

	v5 := &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 5, Path: "files/cluster_snapshot/1/2/ch/100/1/5-a3/snapshot"}
	require.NoError(t, m.UpdateClusterStatsSnapshot(ctx, v4, v5))

	// 3. Concurrent segment change publish preserves DataView.ClusterStats untouched (Zero-Abort concurrent writes).
	publishAndCommit(t, m, ChangeGroupDataViewEvent{
		CollectionID:         1,
		NewSegments:          []LoadableSegment{segment(11, "ch", 2)},
		SupersededSegmentIDs: []int64{9},
	})

	latest, err := m.Latest(ctx, 1)
	require.NoError(t, err)
	part := ClusterPartition(latest.DataView(), scope)
	require.Len(t, part.ClusterStats, 1)
	require.True(t, proto.Equal(v5, FindPartitionClusterSnapshotRef("files", latest.DataView(), scope)))
	latest.Deref()

	// 4. DDL Truncate clears ClusterStats from DataView without needing any truncate_incarnation field:
	// an old pre-truncate Refresh CAS (expected=v5, next=v6) fails 100%, and even after a fresh Init
	// publishes v1 with a new attemptUUID, an old Refresh from an earlier v1 attemptUUID also fails CAS!
	require.NoError(t, m.ClearCollectionClusterStats(ctx, 1))
	v6Stale := &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 6, Path: "files/cluster_snapshot/1/2/ch/100/1/6-a4/snapshot"}
	require.ErrorIs(t, m.UpdateClusterStatsSnapshot(ctx, v5, v6Stale), merr.ErrDataIntegrity)

	latest2, err := m.Latest(ctx, 1)
	require.NoError(t, err)
	defer latest2.Deref()
	require.Empty(t, ClusterPartition(latest2.DataView(), scope).ClusterStats)
}

func TestUpdateClusterStatsSnapshotScopeValidationDropAndLeaseGCProtection(t *testing.T) {
	ctx := t.Context()
	m, _ := newTestManager()
	_, err := m.OnCreateCollection(ctx, CreateCollectionDataViewEvent{CollectionID: 1, VChannels: []string{"ch"}})
	require.NoError(t, err)
	flushAndCommit(t, m, FlushDataViewEvent{CollectionID: 1, Segments: []LoadableSegment{segment(8, "ch", 2)}})

	// 1. Invalid scope on removal (expected != nil, next == nil) must NOT leak m.states[0].
	err = m.UpdateClusterStatsSnapshot(ctx, &clusteringpb.ClusterSnapshotRef{Scope: &clusteringpb.ClusterScope{}}, nil)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	m.mu.RLock()
	_, leakedZero := m.states[0]
	m.mu.RUnlock()
	require.False(t, leakedZero)

	// 2. Active DataViewRef lease pins both segment IDs and cluster snapshot paths across OnDropCollection until Deref().
	scope := &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, Channel: "ch", FieldId: 100}
	v1OldAttempt := &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 1, Path: "files/cluster_snapshot/1/2/ch/100/1/1-attemptA/snapshot"}
	require.NoError(t, m.UpdateClusterStatsSnapshot(ctx, nil, v1OldAttempt))

	// Truncate + new Init with fresh attemptUUID rejects old Refresh attemptUUID via expected_snapshot CAS.
	require.NoError(t, m.ClearCollectionClusterStats(ctx, 1))
	v1NewAttempt := &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 1, Path: "files/cluster_snapshot/1/2/ch/100/1/1-attemptB/snapshot"}
	require.NoError(t, m.UpdateClusterStatsSnapshot(ctx, nil, v1NewAttempt))
	v2FromOld := &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 2, Path: "files/cluster_snapshot/1/2/ch/100/1/2-attemptA2/snapshot"}
	require.ErrorIs(t, m.UpdateClusterStatsSnapshot(ctx, v1OldAttempt, v2FromOld), merr.ErrDataIntegrity)

	lease, err := m.Latest(ctx, 1)
	require.NoError(t, err)
	require.NotNil(t, lease)

	_, err = m.OnDropCollection(ctx, 1)
	require.NoError(t, err)
	require.True(t, m.ReferencedClusterSnapshots("files")[v1NewAttempt.GetPath()], "active Refresh/QueryView lease must keep snapshot protected after drop")
	_, segPinned := m.ReferencedSegments()[8]
	require.True(t, segPinned, "active Refresh DataViewRef lease must keep segments protected after drop")

	lease.Deref()
	require.False(t, m.ReferencedClusterSnapshots("files")[v1NewAttempt.GetPath()])

	// 3. Dropped collection returns ErrCollectionNotFound instead of nil.
	v2 := &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 2, Path: "files/cluster_snapshot/1/2/ch/100/1/2-attemptB2/snapshot"}
	require.ErrorIs(t, m.UpdateClusterStatsSnapshot(ctx, v1NewAttempt, v2), merr.ErrCollectionNotFound)
}
