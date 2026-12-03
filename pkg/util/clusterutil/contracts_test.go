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
		FormatVersion: 1,
		Scope:         &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, Channel: "channel", FieldId: 100},
		Version:       3, MetricType: "L2", DataType: schemapb.DataType_FloatVector, Dim: 4,
		ClusterIds: []int64{11, 999, 42}, ClusterGroupIds: []int64{7, 7, 8},
		CentroidsFile: "keys", CentroidsFileSize: 48,
		HeadIndexFiles: []string{"head"}, HeadIndexVersion: 1, HeadIndexParams: map[string]string{"index_type": "FLAT"},
		ClusterCountFile: "counts",
	}
}

func TestSnapshotStableIDRoundTrip(t *testing.T) {
	source := testSnapshot()
	snapshot, err := NewSnapshot(source)
	require.NoError(t, err)
	source.ClusterIds[0] = 77
	cp := snapshot.Metadata()
	cp.ClusterGroupIds[0] = 90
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
	ref := &clusteringpb.ClusterSnapshotRef{Scope: testSnapshot().Scope, Version: 3, Path: "files/cluster_snapshot/1/2/channel/100/3"}
	require.NoError(t, ValidateSnapshotBinding(restored.Metadata(), ref))
	ref.Scope.PartitionId++
	require.ErrorIs(t, ValidateSnapshotBinding(restored.Metadata(), ref), merr.ErrServiceInternal)
}

func TestSnapshotMalformedPersistedState(t *testing.T) {
	for name, mutate := range map[string]func(*clusteringpb.ClusterStatsSnapshot){
		"missing scope":    func(s *clusteringpb.ClusterStatsSnapshot) { s.Scope = nil },
		"duplicate key":    func(s *clusteringpb.ClusterStatsSnapshot) { s.ClusterIds[2] = s.ClusterIds[0] },
		"unaligned groups": func(s *clusteringpb.ClusterStatsSnapshot) { s.ClusterGroupIds = nil },
		"negative group":   func(s *clusteringpb.ClusterStatsSnapshot) { s.ClusterGroupIds[0] = -1 },
		"missing head":     func(s *clusteringpb.ClusterStatsSnapshot) { s.HeadIndexFiles = nil },
		"missing counts":   func(s *clusteringpb.ClusterStatsSnapshot) { s.ClusterCountFile = "" },
		"unknown format":   func(s *clusteringpb.ClusterStatsSnapshot) { s.FormatVersion++ },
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
	next.CentroidsFile = "next-keys"
	next.HeadIndexFiles = []string{"next-head"}
	next.ClusterCountFile = "next-counts"
	require.NoError(t, old.ValidateSuccessor(next))
	for name, mutate := range map[string]func(*clusteringpb.ClusterStatsSnapshot){
		"K": func(s *clusteringpb.ClusterStatsSnapshot) {
			s.ClusterIds = s.ClusterIds[1:]
			s.ClusterGroupIds = s.ClusterGroupIds[1:]
		},
		"cluster ID": func(s *clusteringpb.ClusterStatsSnapshot) { s.ClusterIds[0] = 12 },
		"group ID":   func(s *clusteringpb.ClusterStatsSnapshot) { s.ClusterGroupIds[0] = 8 },
		"scope":      func(s *clusteringpb.ClusterStatsSnapshot) { s.Scope.FieldId++ },
		"version":    func(s *clusteringpb.ClusterStatsSnapshot) { s.Version-- },
		"geometry":   func(s *clusteringpb.ClusterStatsSnapshot) { s.Dim++ },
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
	require.NoError(t, ValidateClusterStatsLogs(100, logs, 3))
	require.Error(t, ValidateClusterStatsLogs(100, logs, 4))
	require.NoError(t, ValidateRowStatsChunks([]string{"first", "second"}, []int64{1, 2}, 3))
	require.Error(t, ValidateRowStatsChunks([]string{"first", "first"}, []int64{1, 2}, 3))
	require.Error(t, ValidateRowStatsChunks([]string{"first", "second"}, []int64{1, math.MaxInt64}, 3))
}

func TestClusterCountsAndDriftPartialRoundTrip(t *testing.T) {
	counts := []int64{10, 0, 42}
	wire, err := MarshalClusterCounts(counts)
	require.NoError(t, err)
	got, err := UnmarshalClusterCounts(wire, 3)
	require.NoError(t, err)
	require.Equal(t, counts, got)
	_, err = UnmarshalClusterCounts(wire, 2)
	require.Error(t, err)

	partial := &DriftPartial{
		TopologyVersion: 7,
		CentroidCount:   3,
		Dim:             2,
		DataType:        schemapb.DataType_FloatVector,
		MetricType:      "L2",
		Positive: BucketSumTable{
			Offsets: []uint32{0, 2},
			Counts:  []uint64{3, 5},
			Sums:    []float64{1.5, -2.5, 0.25, 4.0},
		},
		Negative: BucketSumTable{
			Offsets: []uint32{0, 1},
			Counts:  []uint64{2, 4},
			Sums:    []float64{0.5, -1.0, 2.0, 3.0},
		},
	}
	pWire, err := MarshalDriftPartial(partial)
	require.NoError(t, err)
	pGot, err := UnmarshalDriftPartial(pWire, 7, 3, 2, schemapb.DataType_FloatVector, "L2")
	require.NoError(t, err)
	require.Equal(t, partial, pGot)
	// Mismatched topology version, metric, or tampered header byte must fail.
	_, err = UnmarshalDriftPartial(pWire, 8, 3, 2, schemapb.DataType_FloatVector, "L2")
	require.Error(t, err)
	_, err = UnmarshalDriftPartial(pWire, 7, 3, 2, schemapb.DataType_FloatVector, "COSINE")
	require.Error(t, err)
	tampered := append([]byte(nil), pWire...)
	tampered[10] ^= 0x01
	_, err = UnmarshalDriftPartial(tampered, 7, 3, 2, schemapb.DataType_FloatVector, "L2")
	require.Error(t, err)

	// Pure-positive and pure-negative partials must also round-trip with 0 bytes for the empty section.
	purePos := &DriftPartial{
		TopologyVersion: 7,
		CentroidCount:   3,
		Dim:             2,
		DataType:        schemapb.DataType_Float16Vector,
		MetricType:      "COSINE",
		Positive: BucketSumTable{
			Offsets: []uint32{1},
			Counts:  []uint64{4},
			Sums:    []float64{1.0, 2.0},
		},
	}
	posWire, err := MarshalDriftPartial(purePos)
	require.NoError(t, err)
	require.Equal(t, driftPartialHeaderSize+4+8+2*8, len(posWire))
	posGot, err := UnmarshalDriftPartial(posWire, 7, 3, 2, schemapb.DataType_Float16Vector, "COSINE")
	require.NoError(t, err)
	require.Equal(t, purePos, posGot)
	require.True(t, posGot.Negative.Empty())
}

func TestClusterPublicationArtifactOwnershipAndPartialManifestReuse(t *testing.T) {
	s := testSnapshot()
	ref := &clusteringpb.ClusterSnapshotRef{Scope: s.Scope, Version: s.Version, Path: "files/cluster_snapshot/1/2/channel/100/3"}
	s.CentroidsFile = "files/cluster_attempt/8/2/centroids"
	s.HeadIndexFiles = []string{"files/cluster_attempt/8/2/head/index"}
	s.ClusterCountFile = "files/cluster_attempt/8/2/cluster_count"
	require.NoError(t, ValidatePublicationArtifacts(s, nil, ref, "files", 8, 2))

	// Partial manifest update: new cluster_count_file under attempt 9/1 while reusing centroids & head from 8/2.
	partial := proto.Clone(s).(*clusteringpb.ClusterStatsSnapshot)
	partial.Version = 4
	partial.CentroidsVersion = EffectiveCentroidsVersion(s)
	partial.ClusterCountFile = "files/cluster_attempt/9/1/cluster_count"
	partialRef := &clusteringpb.ClusterSnapshotRef{Scope: s.Scope, Version: 4, Path: "files/cluster_snapshot/1/2/channel/100/4"}
	require.NoError(t, ValidatePublicationArtifacts(partial, s, partialRef, "files", 9, 1))

	// Permuting cluster_ids while reusing centroids or head must be rejected.
	permuted := proto.Clone(partial).(*clusteringpb.ClusterStatsSnapshot)
	permuted.ClusterIds[0], permuted.ClusterIds[1] = permuted.ClusterIds[1], permuted.ClusterIds[0]
	require.Error(t, ValidatePublicationArtifacts(permuted, s, partialRef, "files", 9, 1))

	// Reusing head while replacing centroids must be rejected.
	staleHead := proto.Clone(partial).(*clusteringpb.ClusterStatsSnapshot)
	staleHead.CentroidsFile = "files/cluster_attempt/9/1/centroids"
	staleHead.CentroidsVersion = 4
	require.Error(t, ValidatePublicationArtifacts(staleHead, s, partialRef, "files", 9, 1))

	for _, key := range []string{"files/analyze_stats/8/head", "files/cluster_attempt/8/2/drift_partial", "files/cluster_attempt/8/1/head", "outside/cluster_attempt/8/2/head"} {
		bad := proto.Clone(s).(*clusteringpb.ClusterStatsSnapshot)
		bad.HeadIndexFiles = []string{key}
		require.Error(t, ValidatePublicationArtifacts(bad, nil, ref, "files", 8, 2), key)
	}
}
