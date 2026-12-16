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

package model

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestSegmentChangeClusterPublicationRoundTrip(t *testing.T) {
	scope := &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, Channel: "ch", FieldId: 100}
	ref := &clusteringpb.ClusterSnapshotRef{
		Scope:   scope,
		Version: 5,
		Path:    "files/cluster_snapshot/1/2/ch/100/1/5-attempt1/snapshot",
	}
	g := &SegmentChangeGroup{
		GroupID: 10, CollectionID: 1, PartitionID: 2, VChannel: "ch",
		Source: SegmentChangeSourceClusterShuffle, SourceJobID: 33, SupersededSegmentIDs: []int64{7},
		Cluster: &SegmentChangeClusterSpec{
			Kind:                ClusterChangeKindShuffle,
			BaseSnapshotVersion: 5,
			ExpectedSnapshot:    ref,
			TargetGroupIDs:      []int64{101, 102},
		},
		ClusterDelta: &ClusterDeltaCommit{
			Scope:               scope,
			BaseSnapshotVersion: 5,
			DeltaLogID:          701,
			GroupRowDeltas:      map[int64]int64{101: 120, 102: -20},
			NullRowDeltas:       map[int64]int64{101: 4},
			ChangedRows:         120,
		},
	}
	require.NoError(t, g.Validate())
	data, err := MarshalSegmentChangeGroup(g)
	require.NoError(t, err)
	restored, err := UnmarshalSegmentChangeGroup(data)
	require.NoError(t, err)
	require.True(t, proto.Equal(g.Cluster.ExpectedSnapshot, restored.Cluster.ExpectedSnapshot))
	require.Equal(t, int64(5), restored.Cluster.BaseSnapshotVersion)
	require.Equal(t, []int64{101, 102}, restored.Cluster.TargetGroupIDs)
	require.Equal(t, int64(701), restored.ClusterDelta.DeltaLogID)
	require.Equal(t, int64(120), restored.ClusterDelta.GroupRowDeltas[101])
	require.Equal(t, int64(4), restored.ClusterDelta.NullRowDeltas[101])

	clone := g.Clone()
	clone.Cluster.ExpectedSnapshot.Scope.FieldId++
	clone.ClusterDelta.GroupRowDeltas[101] = 999
	require.Equal(t, int64(100), g.Cluster.ExpectedSnapshot.Scope.FieldId)
	require.Equal(t, int64(120), g.ClusterDelta.GroupRowDeltas[101])

	for _, mutate := range []func(*SegmentChangeGroup){
		func(g *SegmentChangeGroup) { g.SourceJobID = 0 },
		func(g *SegmentChangeGroup) { g.VChannel = "other" },
		func(g *SegmentChangeGroup) { g.Cluster.Kind = ClusterChangeKindTopologyReplace },
		func(g *SegmentChangeGroup) { g.Cluster.BaseSnapshotVersion = 0 },
		func(g *SegmentChangeGroup) { g.Cluster.ExpectedSnapshot.Scope = nil },
		func(g *SegmentChangeGroup) { g.Cluster.ExpectedSnapshot.Path = "" },
		func(g *SegmentChangeGroup) {
			g.Cluster.ExpectedSnapshot = proto.Clone(ref).(*clusteringpb.ClusterSnapshotRef)
			g.Cluster.ExpectedSnapshot.Scope.FieldId++
		},
		func(g *SegmentChangeGroup) { g.Source = SegmentChangeSourceMixCompaction },
	} {
		clone := g.Clone()
		mutate(clone)
		require.ErrorIs(t, clone.Validate(), merr.ErrDataIntegrity)
	}
}

func TestPublicationRejectsMisdirectedOrLegacy6LevelSnapshotKey(t *testing.T) {
	scope := &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, Channel: "ch", FieldId: 100}
	g := &SegmentChangeGroup{
		GroupID: 10, CollectionID: 1, PartitionID: 2, VChannel: "ch",
		Source: SegmentChangeSourceClusterShuffle, SourceJobID: 33,
		Cluster: &ClusterChangeState{
			Kind:                ClusterChangeKindShuffle,
			BaseSnapshotVersion: 5,
			ExpectedSnapshot:    &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 5, Path: "files/cluster_snapshot/1/2/ch/100/1/5-abc/snapshot"},
		},
	}
	require.NoError(t, g.Validate())
	for _, tc := range []struct {
		name string
		path string
	}{
		{"expected points to other field", "files/cluster_snapshot/1/2/ch/101/1/5-abc/snapshot"},
		{"expected points to other version", "files/cluster_snapshot/1/2/ch/100/1/4-abc/snapshot"},
		{"legacy 6-level path missing analyze_version", "files/cluster_snapshot/1/2/ch/100/5-abc/snapshot"},
		{"zero analyze_version", "files/cluster_snapshot/1/2/ch/100/0/5-abc/snapshot"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			other := g.Clone()
			other.Cluster.ExpectedSnapshot.Path = tc.path
			require.ErrorIs(t, other.Validate(), merr.ErrDataIntegrity)
			wire, err := MarshalSegmentChangeGroup(other)
			require.NoError(t, err)
			_, err = UnmarshalSegmentChangeGroup(wire)
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
		})
	}
}
