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
	ref := &clusteringpb.ClusterSnapshotRef{Scope: &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, Channel: "ch", FieldId: 100}, Version: 5, Path: "files/cluster_snapshot/1/2/ch/100/5"}
	g := &SegmentChangeGroup{
		GroupID: 10, CollectionID: 1, PartitionID: 2, VChannel: "ch",
		Source: SegmentChangeSourceClustering, SourceJobID: 33, SupersededSegmentIDs: []int64{7},
		Cluster: &ClusterChangeState{PublishedSnapshot: ref},
	}
	require.NoError(t, g.Validate())
	data, err := MarshalSegmentChangeGroup(g)
	require.NoError(t, err)
	restored, err := UnmarshalSegmentChangeGroup(data)
	require.NoError(t, err)
	require.True(t, proto.Equal(g.Cluster.PublishedSnapshot, restored.Cluster.PublishedSnapshot))
	clone := g.Clone()
	clone.Cluster.PublishedSnapshot.Scope.FieldId++
	require.Equal(t, int64(100), g.Cluster.PublishedSnapshot.Scope.FieldId)
	for _, mutate := range []func(*SegmentChangeGroup){
		func(g *SegmentChangeGroup) { g.SourceJobID = 0 },
		func(g *SegmentChangeGroup) { g.VChannel = "other" },
		func(g *SegmentChangeGroup) { g.Cluster.PublishedSnapshot.Scope = nil },
		func(g *SegmentChangeGroup) { g.Cluster.PublishedSnapshot.Path = "" },
		func(g *SegmentChangeGroup) {
			g.Cluster.ExpectedSnapshot = proto.Clone(ref).(*clusteringpb.ClusterSnapshotRef)
			g.Cluster.ExpectedSnapshot.Scope.FieldId++
		},
		func(g *SegmentChangeGroup) {
			g.Cluster.ExpectedSnapshot = proto.Clone(ref).(*clusteringpb.ClusterSnapshotRef)
			g.Cluster.ExpectedSnapshot.Path = "other-root/cluster_snapshot/1/2/ch/100/5"
		},
		func(g *SegmentChangeGroup) { g.Source = SegmentChangeSourceMixCompaction },
	} {
		clone := g.Clone()
		mutate(clone)
		require.ErrorIs(t, clone.Validate(), merr.ErrDataIntegrity)
	}
	// An all-deleted shuffle or pure-L2 repair keeps its previous immutable snapshot.
	g.Cluster.ExpectedSnapshot = proto.Clone(ref).(*clusteringpb.ClusterSnapshotRef)
	require.NoError(t, g.Validate())
	g.Cluster.PublishedSnapshot.Version++
	g.Cluster.PublishedSnapshot.Path = "files/cluster_snapshot/1/2/ch/100/6"
	require.NoError(t, g.Validate())
}

func TestPublicationRejectsMisdirectedSnapshotKey(t *testing.T) {
	scope := &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, Channel: "ch", FieldId: 100}
	g := &SegmentChangeGroup{
		GroupID: 10, CollectionID: 1, PartitionID: 2, VChannel: "ch",
		Source: SegmentChangeSourceClustering, SourceJobID: 33,
		Cluster: &ClusterChangeState{
			ExpectedSnapshot:  &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 5, Path: "files/cluster_snapshot/1/2/ch/100/5"},
			PublishedSnapshot: &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 6, Path: "files/cluster_snapshot/1/2/ch/100/6"},
		},
	}
	require.NoError(t, g.Validate())
	for _, tc := range []struct {
		name string
		ref  func(*ClusterChangeState) *clusteringpb.ClusterSnapshotRef
		path string
	}{
		{"expected points to other field", func(c *ClusterChangeState) *clusteringpb.ClusterSnapshotRef { return c.ExpectedSnapshot }, "files/cluster_snapshot/1/2/ch/101/5"},
		{"expected points to other version", func(c *ClusterChangeState) *clusteringpb.ClusterSnapshotRef { return c.ExpectedSnapshot }, "files/cluster_snapshot/1/2/ch/100/4"},
		{"published points to other field", func(c *ClusterChangeState) *clusteringpb.ClusterSnapshotRef { return c.PublishedSnapshot }, "files/cluster_snapshot/1/2/ch/101/6"},
		{"published points to other version", func(c *ClusterChangeState) *clusteringpb.ClusterSnapshotRef { return c.PublishedSnapshot }, "files/cluster_snapshot/1/2/ch/100/7"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			other := g.Clone()
			tc.ref(other.Cluster).Path = tc.path
			require.ErrorIs(t, other.Validate(), merr.ErrDataIntegrity)
			wire, err := MarshalSegmentChangeGroup(other)
			require.NoError(t, err)
			_, err = UnmarshalSegmentChangeGroup(wire)
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
		})
	}
}

func TestClusterPublicationFrozenAttemptRoundTrip(t *testing.T) {
	g := &SegmentChangeGroup{
		GroupID: 1, CollectionID: 2, PartitionID: 3, SourceJobID: 4,
		Source: SegmentChangeSourceClustering, VChannel: "ch", SupersededSegmentIDs: []int64{8},
		Cluster: &ClusterChangeState{
			Attempt:           7,
			InputDigest:       "11b58503e18ce361d387606761f1b3b175092a5dff321bd648ef4c9e03ce1de6",
			PublishedSnapshot: &clusteringpb.ClusterSnapshotRef{Scope: &clusteringpb.ClusterScope{CollectionId: 2, PartitionId: 3, Channel: "ch", FieldId: 5}, Version: 6, Path: "cluster_snapshot/2/3/ch/5/6"},
		},
	}
	wire, err := MarshalSegmentChangeGroup(g)
	require.NoError(t, err)
	loaded, err := UnmarshalSegmentChangeGroup(wire)
	require.NoError(t, err)
	require.Equal(t, g.Cluster.InputDigest, loaded.Cluster.InputDigest)
	require.Equal(t, g.Cluster.Attempt, loaded.Cluster.Attempt)
}

func TestClusterSortMustFinalizeBeforeReady(t *testing.T) {
	ref := &clusteringpb.ClusterSnapshotRef{Scope: &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, Channel: "ch", FieldId: 100}, Version: 5, Path: "files/cluster_snapshot/1/2/ch/100/5"}
	g := &SegmentChangeGroup{
		GroupID: 10, CollectionID: 1, PartitionID: 2, VChannel: "ch",
		Source: SegmentChangeSourceClustering, SourceJobID: 33, SupersededSegmentIDs: []int64{7},
		Cluster: &ClusterChangeState{
			Attempt:           1,
			InputDigest:       "11b58503e18ce361d387606761f1b3b175092a5dff321bd648ef4c9e03ce1de6",
			CandidateSnapshot: ref,
			PublishedSnapshot: ref,
		},
	}
	for _, state := range []SegmentChangeState{SegmentChangeStateReady, SegmentChangeStateCommitted} {
		g.State = state
		require.ErrorIs(t, g.Validate(), merr.ErrDataIntegrity)
	}
}

func TestClusterAttemptRetainsAllocatedSegmentIDsAcrossRestart(t *testing.T) {
	ref := &clusteringpb.ClusterSnapshotRef{Scope: &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, Channel: "ch", FieldId: 100}, Version: 5, Path: "files/cluster_snapshot/1/2/ch/100/5"}
	g := &SegmentChangeGroup{
		GroupID: 10, CollectionID: 1, PartitionID: 2, VChannel: "ch",
		Source: SegmentChangeSourceClustering, SourceJobID: 33, State: SegmentChangeStateAborted,
		InitialSegmentIDs: []int64{11}, NewSegmentIDs: []int64{12},
		SortJobs: map[int64]SegmentChangeSortJob{20: {InputSegmentID: 11, OutputSegmentID: 12}},
		Cluster: &ClusterChangeState{
			CandidateSnapshot: ref,
			PublishedSnapshot: ref,
			UnusedOutputIDs:   []int64{13},
			PendingSorts:      map[int64]SegmentChangeSortJob{21: {InputSegmentID: 12, OutputSegmentID: 14}},
		},
	}
	wire, err := MarshalSegmentChangeGroup(g)
	require.NoError(t, err)
	loaded, err := UnmarshalSegmentChangeGroup(wire)
	require.NoError(t, err)
	for _, id := range []int64{11, 12, 13, 14} {
		require.Contains(t, loaded.ClusterOwnedOutputIDs(), id)
	}
	clone := loaded.Clone()
	delete(clone.Cluster.PendingSorts, 21)
	clone.Cluster.UnusedOutputIDs[0] = 15
	require.Contains(t, loaded.ClusterOwnedOutputIDs(), int64(13))
	require.Contains(t, loaded.ClusterOwnedOutputIDs(), int64(14))
}
