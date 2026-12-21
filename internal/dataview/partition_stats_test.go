package dataview

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

func TestPartitionStatsSnapshotInheritance(t *testing.T) {
	view := &viewpb.DataViewOfCollection{}
	require.NoError(t, addSegments(view, []LoadableSegment{{SegmentID: 10, VChannel: "p_1v0", PartitionID: 2, PartitionStatsVersion: 7}}, 0))
	previous := proto.Clone(view).(*viewpb.DataViewOfCollection)
	require.NoError(t, addSegments(view, []LoadableSegment{{SegmentID: 11, VChannel: "p_1v0", PartitionID: 2}}, 0))
	require.Equal(t, int64(7), view.Shards[0].Partitions[0].PartitionStatsVersion)
	require.NoError(t, rebuildSegments(view, []LoadableSegment{{SegmentID: 20, VChannel: "p_1v0", PartitionID: 2, PartitionStatsVersion: 8}}))
	require.Equal(t, int64(8), view.Shards[0].Partitions[0].PartitionStatsVersion)
	require.Equal(t, int64(7), previous.Shards[0].Partitions[0].PartitionStatsVersion)
	// A stats-only update must not compare equal to the previous snapshot.
	latest := proto.Clone(view).(*viewpb.DataViewOfCollection)
	require.NoError(t, addSegments(view, []LoadableSegment{{SegmentID: 20, VChannel: "p_1v0", PartitionID: 2, PartitionStatsVersion: 9}}, 0))
	require.False(t, proto.Equal(latest, view))
}

func TestGlobalClusterPublicationEmptyPartitionRecompute(t *testing.T) {
	scope := &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, Channel: "ch", FieldId: 100}
	ref := &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 4, Path: "files/cluster_snapshot/1/2/ch/100/1/4-a1/snapshot"}
	other := proto.Clone(ref).(*clusteringpb.ClusterSnapshotRef)
	other.Scope.FieldId = 101
	other.Path = "files/cluster_snapshot/1/2/ch/101/1/4-a2/snapshot"
	view := &viewpb.DataViewOfCollection{CollectionId: 1}
	require.NoError(t, addSegments(view, []LoadableSegment{{SegmentID: 8, VChannel: "ch", PartitionID: 2}}, 0))
	view.Shards[0].Partitions[0].ClusterStats = []*clusteringpb.ClusterSnapshotRef{ref, other}
	require.NoError(t, rebuildSegments(view, nil))
	require.Len(t, view.Shards[0].Partitions, 1, "physical retirement of the last segment must retain initialized fields")
	require.Empty(t, view.Shards[0].Partitions[0].SegmentIds)
	require.Equal(t, []*clusteringpb.ClusterSnapshotRef{ref, other}, view.Shards[0].Partitions[0].ClusterStats)
}
