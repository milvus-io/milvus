package qviews

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

func TestPlacementBuilderPreservesSource(t *testing.T) {
	source := &viewpb.QueryViewOfShard{
		Meta: &viewpb.QueryViewMeta{
			CollectionId: 1, ReplicaId: 2, Vchannel: "v1",
			Version:                   &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{StreamingVersion: 3, CompactVersion: 4}, QueryVersion: 5},
			MinimumHandoffDataVersion: &viewpb.DataVersion{StreamingVersion: 2, CompactVersion: 1},
			RequiredStreamingVersion:  3,
			SchemaVersion:             6, LoadInfoVersion: 7, TransformStartAfterTimetick: 8,
			State:       viewpb.QueryViewState_QueryViewStatePreparing,
			GlobalStats: []*viewpb.FieldGlobalStatsRef{{FieldId: 100, GlobalId: 1, Version: 3}},
			Control:     &viewpb.QueryViewControl{PreparationPriority: 4},
			SplitSource: &viewpb.SplitSource{ParentVchannel: "s0", GrowingStartAfterTimetick: 9, SwitchTimetick: 10},
		},
		QueryNode:     []*viewpb.QueryViewOfQueryNode{{NodeId: 10, Partitions: []*viewpb.QueryViewOfPartition{{PartitionId: 100, SegmentIds: []int64{101, 102}, SegmentManifestVersions: []int64{11, 12}}}}},
		StreamingNode: &viewpb.QueryViewOfStreamingNode{PartitionStats: []*viewpb.ClusteredPartitionStats{{PartitionId: 100, Version: 13}, {PartitionId: 200, Version: 14}}},
	}
	original := proto.Clone(source).(*viewpb.QueryViewOfShard)
	builder := NewQueryViewAtCoordBuilderFromView(source)
	require.True(t, proto.Equal(source, builder.Build()))
	builder.Assignments()[20] = map[int64][]int64{100: {102}}
	builder.Assignments()[10][100] = []int64{101}
	moved := builder.Build()
	require.True(t, proto.Equal(original, source), "the live source must remain immutable")
	require.True(t, proto.Equal(original.Meta, moved.Meta))
	require.True(t, proto.Equal(original.StreamingNode, moved.StreamingNode))
	require.Equal(t, []int64{12}, moved.QueryNode[1].Partitions[0].SegmentManifestVersions)
	// A placement snapshot is detached from its source. Build itself retains
	// the existing ownership contract for assignments.
	source.Meta.SplitSource.ParentVchannel = "mutated"
	source.Meta.SplitSource.SwitchTimetick = 999
	source.Meta.GlobalStats[0].Version = 999
	source.QueryNode[0].Partitions[0].SegmentIds[0] = 999
	source.StreamingNode.PartitionStats[0].Version = 999
	rebuilt := builder.Build()
	require.True(t, proto.Equal(original.Meta, rebuilt.Meta))
	require.Equal(t, int64(101), rebuilt.QueryNode[0].Partitions[0].SegmentIds[0])
	require.Equal(t, int64(13), rebuilt.StreamingNode.PartitionStats[0].Version)
}

func TestQueryViewMetaBuilderFieldGuard(t *testing.T) {
	// Guard against silently dropping new QueryViewMeta fields in QueryViewAtCoordBuilder.
	// When adding a field to viewpb.QueryViewMeta, update QueryViewAtCoordBuilder
	// (FromView, FromDataView, FromMetadata, Build) and add the field name here.
	expectedFields := []string{
		"collection_id",
		"replica_id",
		"vchannel",
		"version",
		"state",
		"load_info_version",
		"transform_start_after_timetick",
		"schema_version",
		"control",
		"required_streaming_version",
		"minimum_handoff_data_version",
		"split_source",
		"global_stats",
	}
	fields := (&viewpb.QueryViewMeta{}).ProtoReflect().Descriptor().Fields()
	actualFields := make([]string, 0, fields.Len())
	for i := 0; i < fields.Len(); i++ {
		actualFields = append(actualFields, string(fields.Get(i).Name()))
	}
	require.ElementsMatch(t, expectedFields, actualFields,
		"QueryViewMeta fields changed; update QueryViewAtCoordBuilder and this guard test")

	// Verify every builder constructor preserves and detaches SplitSource and GlobalStats.
	wantRef := &viewpb.FieldGlobalStatsRef{FieldId: 100, GlobalId: 1, Version: 3}
	wantSplit := &viewpb.SplitSource{
		ParentVchannel:            "s0",
		GrowingStartAfterTimetick: 100,
		SwitchTimetick:            200,
	}

	dvSplit := proto.CloneOf(wantSplit)
	dvRef := proto.CloneOf(wantRef)
	fromDV := NewQueryViewAtCoordBuilder(1, &viewpb.DataViewOfCollection{
		CollectionId: 10,
		DataVersion:  &viewpb.DataVersion{StreamingVersion: 2, CompactVersion: 1},
		Shards: []*viewpb.DataViewOfShard{{
			Vchannel:    "t1",
			SplitSource: dvSplit,
			GlobalStats: []*viewpb.FieldGlobalStatsRef{dvRef},
		}},
	}, "t1")
	dvSplit.ParentVchannel = "mutated"
	dvRef.Version = 999
	require.True(t, proto.Equal(wantRef, fromDV.Build().Meta.GlobalStats[0]))
	require.True(t, proto.Equal(wantSplit, fromDV.Build().GetMeta().GetSplitSource()))

	metaSplit := proto.CloneOf(wantSplit)
	metaRef := proto.CloneOf(wantRef)
	fromMeta := NewQueryViewAtCoordBuilderFromMetadata(ShardID{ReplicaID: 1, VChannel: "t1"}, QueryViewBuilderMetadata{
		CollectionID: 10,
		DataVersion:  DataVersion{StreamingVersion: 2, CompactVersion: 1},
		SplitSource:  metaSplit,
		GlobalStats:  []*viewpb.FieldGlobalStatsRef{metaRef},
	})
	metaSplit.SwitchTimetick = 999
	metaRef.Version = 999
	builtMeta := fromMeta.Build()
	require.True(t, proto.Equal(wantRef, builtMeta.Meta.GlobalStats[0]))
	require.True(t, proto.Equal(wantSplit, builtMeta.GetMeta().GetSplitSource()))

	// Mutating a built view must not mutate the builder's copy.
	builtMeta.Meta.SplitSource.GrowingStartAfterTimetick = 888
	builtMeta.Meta.GlobalStats[0].Version = 888
	require.True(t, proto.Equal(wantRef, fromMeta.Build().Meta.GlobalStats[0]))
	require.True(t, proto.Equal(wantSplit, fromMeta.Build().GetMeta().GetSplitSource()))
}
