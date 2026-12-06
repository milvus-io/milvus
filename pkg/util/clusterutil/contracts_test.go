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

package clusterutil

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func testSnapshot() *clusteringpb.ClusterStatsSnapshot {
	return &clusteringpb.ClusterStatsSnapshot{
		FormatVersion:   1,
		Scope:           &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, Channel: "channel", FieldId: 100},
		Version:         3,
		TopologyVersion: 3,
		DataType:        schemapb.DataType_FloatVector,
		GroupLiveRows:   map[int64]int64{7: 20, 8: 10},
		Spec: &clusteringpb.ClusterStatsSnapshot_Vector{
			Vector: &clusteringpb.VectorClusterSpec{
				CentroidsVersion:  3,
				MetricType:        "L2",
				Dim:               4,
				ClusterIds:        []int64{11, 999, 42},
				ClusterGroupIds:   []int64{7, 7, 8},
				CentroidsFile:     "keys",
				CentroidsFileSize: 48,
				HeadIndexFiles:    []string{"head"},
				HeadIndexVersion:  1,
				HeadIndexParams:   map[string]string{"index_type": "FLAT"},
				ClusterCountFile:  "counts",
			},
		},
	}
}

func TestSnapshotStableIDRoundTrip(t *testing.T) {
	source := testSnapshot()
	snapshot, err := NewSnapshot(source)
	require.NoError(t, err)
	source.GetVector().ClusterIds[0] = 77
	cp := snapshot.Metadata()
	cp.GetVector().ClusterGroupIds[0] = 90
	group, found := snapshot.Group(11)
	require.True(t, found)
	require.Equal(t, int64(7), group)
	bytes, err := snapshot.MarshalBinary()
	require.NoError(t, err)
	restored, err := UnmarshalSnapshot(bytes)
	require.NoError(t, err)
	require.True(t, proto.Equal(snapshot.Metadata(), restored.Metadata()))
	for offset, id := range []int64{11, 999, 42} {
		clusterID, ok := restored.ClusterID(offset)
		require.True(t, ok)
		require.Equal(t, id, clusterID)
		i, ok := restored.Offset(id)
		require.True(t, ok)
		require.Equal(t, offset, i)
		g, ok := restored.Group(id)
		require.True(t, ok)
		require.Equal(t, []int64{7, 7, 8}[offset], g)
	}
	_, ok := restored.Offset(1)
	require.False(t, ok)
	_, ok = restored.ClusterID(-1)
	require.False(t, ok)
	_, ok = restored.ClusterID(3)
	require.False(t, ok)
	ref := &clusteringpb.ClusterSnapshotRef{Scope: testSnapshot().Scope, Version: 3, TopologyVersion: 3, Path: "files/cluster_snapshot/1/2/channel/100/3/snapshot"}
	require.NoError(t, ValidateSnapshotBinding(restored.Metadata(), ref))
	ref.Scope.PartitionId++
	require.ErrorIs(t, ValidateSnapshotBinding(restored.Metadata(), ref), merr.ErrServiceInternal)
}

func TestSnapshotMalformedPersistedState(t *testing.T) {
	for name, mutate := range map[string]func(*clusteringpb.ClusterStatsSnapshot){
		"missing scope":    func(s *clusteringpb.ClusterStatsSnapshot) { s.Scope = nil },
		"duplicate key":    func(s *clusteringpb.ClusterStatsSnapshot) { s.GetVector().ClusterIds[2] = s.GetVector().ClusterIds[0] },
		"unaligned groups": func(s *clusteringpb.ClusterStatsSnapshot) { s.GetVector().ClusterGroupIds = nil },
		"negative group":   func(s *clusteringpb.ClusterStatsSnapshot) { s.GetVector().ClusterGroupIds[0] = -1 },
		"missing head":     func(s *clusteringpb.ClusterStatsSnapshot) { s.GetVector().HeadIndexFiles = nil },
		"missing counts":   func(s *clusteringpb.ClusterStatsSnapshot) { s.GetVector().ClusterCountFile = "" },
		"unknown format":   func(s *clusteringpb.ClusterStatsSnapshot) { s.FormatVersion++ },
		"missing spec":     func(s *clusteringpb.ClusterStatsSnapshot) { s.Spec = nil },
	} {
		t.Run(name, func(t *testing.T) {
			source := testSnapshot()
			mutate(source)
			require.ErrorIs(t, ValidateSnapshot(source), merr.ErrServiceInternal)
			data, err := proto.Marshal(source)
			require.NoError(t, err)
			_, err = UnmarshalSnapshot(data)
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
		})
	}
	_, err := UnmarshalSnapshot([]byte{0xff})
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
}

func TestSnapshotSuccessorKeepsFixedIdentities(t *testing.T) {
	old, err := NewSnapshot(testSnapshot())
	require.NoError(t, err)
	next := old.Metadata()
	next.Version++
	next.GetVector().CentroidsVersion = next.Version
	next.GetVector().CentroidsFile = "next-keys"
	next.GetVector().HeadIndexFiles = []string{"next-head"}
	next.GetVector().ClusterCountFile = "next-counts"
	require.NoError(t, old.ValidateSuccessor(next))
	for name, mutate := range map[string]func(*clusteringpb.ClusterStatsSnapshot){
		"K": func(s *clusteringpb.ClusterStatsSnapshot) {
			s.GetVector().ClusterIds = s.GetVector().ClusterIds[1:]
			s.GetVector().ClusterGroupIds = s.GetVector().ClusterGroupIds[1:]
		},
		"cluster ID": func(s *clusteringpb.ClusterStatsSnapshot) { s.GetVector().ClusterIds[0] = 12 },
		"group ID":   func(s *clusteringpb.ClusterStatsSnapshot) { s.GetVector().ClusterGroupIds[0] = 8 },
		"scope":      func(s *clusteringpb.ClusterStatsSnapshot) { s.Scope.FieldId++ },
		"version":    func(s *clusteringpb.ClusterStatsSnapshot) { s.Version-- },
		"geometry":   func(s *clusteringpb.ClusterStatsSnapshot) { s.GetVector().Dim++ },
	} {
		t.Run(name, func(t *testing.T) {
			candidate := proto.Clone(next).(*clusteringpb.ClusterStatsSnapshot)
			mutate(candidate)
			require.Error(t, old.ValidateSuccessor(candidate))
		})
	}
}

func TestSegmentClusterStatsPhysicalCoverage(t *testing.T) {
	logs := []*datapb.FieldBinlog{{
		FieldID: 100,
		Binlogs: []*datapb.Binlog{{LogID: 1, LogPath: "first", EntriesNum: 1}, {LogID: 2, LogPath: "second", EntriesNum: 2}},
	}}
	require.NoError(t, ValidateVectorClusterLogs(100, logs, 3))
	require.Error(t, ValidateVectorClusterLogs(100, logs, 4))
	require.NoError(t, ValidateVectorRowStatsChunks([]string{"first", "second"}, []int64{1, 2}, 3))
	require.Error(t, ValidateVectorRowStatsChunks([]string{"first", "first"}, []int64{1, 2}, 3))
	require.Error(t, ValidateVectorRowStatsChunks([]string{"first", "second"}, []int64{1, math.MaxInt64}, 3))
}

func TestClusterCountsRoundTrip(t *testing.T) {
	counts := []int64{10, 0, 42}
	wire, err := MarshalVectorClusterCounts(counts)
	require.NoError(t, err)
	got, err := UnmarshalVectorClusterCounts(wire, 3)
	require.NoError(t, err)
	require.Equal(t, counts, got)
	_, err = UnmarshalVectorClusterCounts(wire, 2)
	require.Error(t, err)
}

func TestClusterPublicationArtifactOwnershipAndPartialManifestReuse(t *testing.T) {
	s := testSnapshot()
	ref := &clusteringpb.ClusterSnapshotRef{Scope: s.Scope, Version: s.Version, TopologyVersion: 3, Path: "files/cluster_snapshot/1/2/channel/100/3/snapshot"}
	s.GetVector().CentroidsFile = "files/cluster_snapshot/1/2/channel/100/3/centroids.bin"
	s.GetVector().HeadIndexFiles = []string{"files/cluster_snapshot/1/2/channel/100/3/head/index"}
	s.GetVector().ClusterCountFile = "files/cluster_snapshot/1/2/channel/100/3/cluster_counts.bin"
	require.NoError(t, ValidatePublicationArtifacts(s, nil, ref, "files"))

	// Partial manifest update (counts-only RefreshStats): new cluster_counts.bin under v4 while reusing centroids & head from v3.
	partial := proto.Clone(s).(*clusteringpb.ClusterStatsSnapshot)
	partial.Version = 4
	partial.GetVector().CentroidsVersion = EffectiveCentroidsVersion(s)
	partial.GetVector().ClusterCountFile = "files/cluster_snapshot/1/2/channel/100/4/cluster_counts.bin"
	partialRef := &clusteringpb.ClusterSnapshotRef{Scope: s.Scope, Version: 4, TopologyVersion: 3, Path: "files/cluster_snapshot/1/2/channel/100/4/snapshot"}
	require.NoError(t, ValidatePublicationArtifacts(partial, s, partialRef, "files"))

	// Permuting cluster_ids while reusing centroids or head must be rejected.
	permuted := proto.Clone(partial).(*clusteringpb.ClusterStatsSnapshot)
	permuted.GetVector().ClusterIds[0], permuted.GetVector().ClusterIds[1] = permuted.GetVector().ClusterIds[1], permuted.GetVector().ClusterIds[0]
	require.Error(t, ValidatePublicationArtifacts(permuted, s, partialRef, "files"))

	// Reusing head while replacing centroids must be rejected.
	staleHead := proto.Clone(partial).(*clusteringpb.ClusterStatsSnapshot)
	staleHead.GetVector().CentroidsFile = "files/cluster_snapshot/1/2/channel/100/4/centroids.bin"
	staleHead.GetVector().CentroidsVersion = 4
	require.Error(t, ValidatePublicationArtifacts(staleHead, s, partialRef, "files"))

	for _, key := range []string{
		"files/analyze_stats/8/head",
		"files/cluster_snapshot/1/2/channel/100/4/head/index",
		"files/cluster_snapshot/1/2/channel/100/3/snapshot",
		"outside/cluster_snapshot/1/2/channel/100/3/head/index",
	} {
		bad := proto.Clone(s).(*clusteringpb.ClusterStatsSnapshot)
		bad.GetVector().HeadIndexFiles = []string{key}
		require.Error(t, ValidatePublicationArtifacts(bad, nil, ref, "files"), key)
	}
}
