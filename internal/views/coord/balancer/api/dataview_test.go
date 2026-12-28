package api

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

func TestPublishedCollectionIndexesAndSummaries(t *testing.T) {
	coll := PrepareCollectionDataView(&CollectionDataView{CollectionID: 1, DataVersion: qviews.DataVersion{StreamingVersion: 2}, Shards: []*ShardDataView{
		nil, {VChannel: "v0", Partitions: []*PartitionDataView{nil, {PartitionID: 10, Segments: []*SegmentDataView{nil, {SegmentID: 100, RowNum: 0, LogicalSize: 10}, {SegmentID: 101, RowNum: 42, LogicalSize: 52}}}}}, {VChannel: "v1"},
	}})
	shard := coll.Shard("v0")
	require.Equal(t, int64(42), coll.TotalRows)
	require.Equal(t, int64(42), shard.TotalRows)
	require.Equal(t, int64(42), shard.Partitions[1].TotalRows)
	require.Equal(t, int64(62), coll.LogicalSize)
	require.Equal(t, int64(62), shard.LogicalSize)
	require.Equal(t, int64(62), shard.Partitions[1].LogicalSize)
	require.Equal(t, 2, shard.SegmentCount)
	segment, ok := coll.Segment(100)
	require.True(t, ok)
	require.Equal(t, int64(10), segment.PartitionID)
	require.Nil(t, coll.Shard("absent"))
	require.Same(t, coll, PrepareCollectionDataView(coll))
	require.Equal(t, int64(62), coll.Shard("v0").LogicalSize, "sharing must not recompute/double counts")
	require.Same(t, shard, coll.Shard("v0"))
	gotSegment, ok := coll.Segment(100)
	require.True(t, ok)
	require.Same(t, segment, gotSegment)
	_, ok = coll.Segment(999)
	require.False(t, ok)
	require.Empty(t, coll.Shard("v1").Partitions)
}

func TestShardSegmentsBySizeAcrossPartitions(t *testing.T) {
	a := &SegmentDataView{SegmentID: 2, LogicalSize: 20}
	b := &SegmentDataView{SegmentID: 5, LogicalSize: 50}
	c := &SegmentDataView{SegmentID: 1, LogicalSize: 20}
	shard := &ShardDataView{Partitions: []*PartitionDataView{
		{PartitionID: 11, Segments: []*SegmentDataView{a, nil, b}},
		{PartitionID: 12, Segments: []*SegmentDataView{c}},
	}}
	PrepareCollectionDataView(&CollectionDataView{Shards: []*ShardDataView{shard}})
	require.Equal(t, []*SegmentDataView{b, c, a}, shard.SegmentsBySize)
	require.Same(t, b, shard.SegmentsBySize[0])
	require.Equal(t, []*SegmentDataView{a, nil, b}, shard.Partitions[0].Segments)
	require.Equal(t, len(shard.SegmentsBySize), shard.SegmentCount)
}

func TestPrepareCollectionDataViewExcludesStandbyShadowShards(t *testing.T) {
	// Put standby T1 before parent S and T2 after S to verify order independence.
	prewarm := PrepareCollectionDataView(&CollectionDataView{
		CollectionID: 1,
		Shards: []*ShardDataView{
			{
				VChannel:    "t1",
				SplitSource: &viewpb.SplitSource{ParentVchannel: "s", SwitchTimetick: 0},
				Partitions:  []*PartitionDataView{{PartitionID: 10, Segments: []*SegmentDataView{{SegmentID: 100, RowNum: 40, LogicalSize: 100}}}},
			},
			{
				VChannel:   "s",
				Partitions: []*PartitionDataView{{PartitionID: 10, Segments: []*SegmentDataView{{SegmentID: 100, RowNum: 40, LogicalSize: 100}}}},
			},
			{
				VChannel:    "t2",
				SplitSource: &viewpb.SplitSource{ParentVchannel: "s", SwitchTimetick: 0},
				Partitions:  []*PartitionDataView{{PartitionID: 10, Segments: []*SegmentDataView{{SegmentID: 100, RowNum: 40, LogicalSize: 100}}}},
			},
		},
	})
	require.Equal(t, int64(40), prewarm.TotalRows, "collection TotalRows must stay 1x during standby prewarm")
	require.Equal(t, int64(100), prewarm.LogicalSize, "collection LogicalSize must stay 1x during standby prewarm")
	require.Equal(t, int64(40), prewarm.Shard("t1").TotalRows)
	require.Equal(t, int64(100), prewarm.Shard("t1").LogicalSize)
	require.True(t, prewarm.IsStandbyShadowShard(prewarm.Shard("t1")))
	require.False(t, prewarm.IsStandbyShadowShard(prewarm.Shard("s")))

	// Post-cutover draining (SwitchTimetick > 0) or absent parent counts shards normally.
	draining := PrepareCollectionDataView(&CollectionDataView{
		CollectionID: 1,
		Shards: []*ShardDataView{
			{
				VChannel:    "t1",
				SplitSource: &viewpb.SplitSource{ParentVchannel: "s", SwitchTimetick: 50},
				Partitions:  []*PartitionDataView{{PartitionID: 10, Segments: []*SegmentDataView{{SegmentID: 101, RowNum: 20, LogicalSize: 50}}}},
			},
			{
				VChannel:    "t2",
				SplitSource: &viewpb.SplitSource{ParentVchannel: "s", SwitchTimetick: 0},
				Partitions:  []*PartitionDataView{{PartitionID: 10, Segments: []*SegmentDataView{{SegmentID: 102, RowNum: 20, LogicalSize: 50}}}},
			},
		},
	})
	require.Equal(t, int64(40), draining.TotalRows)
	require.Equal(t, int64(100), draining.LogicalSize)
}
