package cache

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/views/coord/balancer/api"
	"github.com/milvus-io/milvus/internal/views/coord/coordview"
	"github.com/milvus-io/milvus/internal/views/coord/loadmgr"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

func TestTargetReplacementFailureAndResourceIndependence(t *testing.T) {
	c := New(nil)
	id := cacheShard(1, 10)
	c.PublishLoadConfig(1, cacheConfig(1, 10), 1)
	c.PublishDataView(1, cacheData(1, id.VChannel, 100))
	for _, node := range []int64{1, 2} {
		c.PublishNode(node, &api.NodeInfo{NodeID: node, Alive: true, ResourceGroup: "rg1"})
	}
	up := cacheStats(1000, 1, 100, coordview.SegmentStateUp, true)
	up.UpNodes = []int64{1}
	up.UpPlacement = &coordview.ViewPlacement{Assignments: map[int64]int64{1000: 1}, PartitionSizes: map[int64]map[int64]int64{1: {1: 100}}}
	c.PublishShard(id, up)
	old := c.GetNode(1)
	require.Equal(t, int64(100), old.TargetSize())
	preparing := *up
	preparing.PreparingNodes = []int64{2}
	preparing.PreparingPlacement = &coordview.ViewPlacement{Assignments: map[int64]int64{1000: 2}, PartitionSizes: map[int64]map[int64]int64{1: {2: 100}}}
	preparing.Segments = map[int64]*coordview.SegmentStats{1000: {SegmentID: 1000, LogicalSize: 100, LostStats: false, Nodes: map[int64]coordview.SegmentState{1: coordview.SegmentStateUp, 2: coordview.SegmentStateReady}}}
	resource := coordview.ResourceKey{SegmentID: 1000, PartitionID: 1, LoadInfoVersion: 1}
	preparing.Resources = map[int64]map[coordview.ResourceKey]struct{}{2: {resource: {}}}
	c.PublishShard(id, &preparing)
	require.Zero(t, c.GetNode(1).TargetSize())
	require.Equal(t, int64(100), c.GetNode(2).TargetSize())
	require.Equal(t, int64(100), c.GetNode(1).Info().UpLogicalSize)
	require.Equal(t, int64(100), old.TargetSize(), "retained node objects never change")
	require.Equal(t, int64(100), c.GetCollection(1).ReplicaSize(10, 2))
	failed := preparing
	failed.PreparingPlacement = nil
	failed.PreparingNodes = nil
	c.PublishShard(id, &failed)
	require.Equal(t, int64(100), c.GetNode(1).TargetSize())
	require.Zero(t, c.GetNode(2).TargetSize())
	require.True(t, c.GetCollection(1).PlacementNode(2).HasResource(resource), "target failure must not erase ready resources")
	require.True(t, c.PublishReplicaActivity(c.GetCollection(1), map[int64]bool{10: false}))
	require.Zero(t, c.GetNode(1).TargetSize())
	require.False(t, c.PublishReplicaActivity(c.GetCollection(1), map[int64]bool{10: false}))
	require.True(t, c.PublishReplicaActivity(c.GetCollection(1), map[int64]bool{10: true}))
	require.Equal(t, int64(100), c.GetNode(1).TargetSize())
	c.PublishLoadConfig(1, nil, 2)
	require.Zero(t, c.GetNode(1).TargetSize())
	require.True(t, c.GetCollection(1).PlacementNode(2).HasResource(resource))
	c.PublishShard(id, nil)
	require.Zero(t, c.GetCollection(1).ReplicaSize(10, 1))
	require.Nil(t, c.GetCollection(1).PlacementNode(2))
}

func TestTargetEligibilityFallbackAndDemandBuckets(t *testing.T) {
	c := New(nil)
	id := cacheShard(1, 10)
	cfg := cacheConfig(1, 10)
	cfg.Replicas = append(cfg.Replicas, &loadmgr.ReplicaAssignment{ReplicaID: 11, ResourceGroup: "rg1"})
	c.PublishLoadConfig(1, cfg, 1)
	c.PublishDataView(1, cacheData(1, id.VChannel, 100))
	for _, node := range []int64{1, 2} {
		c.PublishNode(node, &api.NodeInfo{NodeID: node, Alive: true, ResourceGroup: "rg1"})
	}
	require.Equal(t, int64(200), c.GetResourceGroup("rg1").Demand(2))
	require.Equal(t, int64(100), c.GetResourceGroup("rg1").Demand(1))
	require.Zero(t, c.GetResourceGroup("rg1").Demand(0))
	stats := cacheStats(1000, 1, 0, coordview.SegmentStateUp, false)
	stats.UpNodes, stats.PreparingNodes = []int64{1}, []int64{2}
	stats.UpPlacement = &coordview.ViewPlacement{Assignments: map[int64]int64{1000: 1}, LostStats: []int64{1000}}
	stats.PreparingPlacement = &coordview.ViewPlacement{Assignments: map[int64]int64{1000: 2}, LostStats: []int64{1000}}
	c.PublishShard(id, stats)
	require.Equal(t, int64(100), c.GetNode(2).TargetContribution(id))
	c.PublishNode(2, nil)
	require.Equal(t, int64(100), c.GetNode(1).TargetSize(), "lost Preparing falls back to surviving Up")
	if node := c.GetNode(2); node != nil {
		require.Zero(t, node.TargetSize())
	}
	c.PublishNode(1, &api.NodeInfo{NodeID: 1, Alive: true, ResourceGroup: "rg2"})
	require.Zero(t, c.GetNode(1).TargetSize(), "unknown-row fallback must still respect RG legality")
	c.PublishNode(1, &api.NodeInfo{NodeID: 1, Alive: true, ResourceGroup: "rg1"})
	c.PublishDataView(1, cacheData(1, id.VChannel, 250))
	require.Equal(t, int64(250), c.GetNode(1).TargetSize())
	require.Equal(t, int64(500), c.GetResourceGroup("rg1").Demand(2))
	c.PublishLoadConfig(1, cacheConfig(1, 10), 2)
	require.Equal(t, int64(250), c.GetResourceGroup("rg1").Demand(2))
	c.PublishLoadConfig(1, nil, 3)
	require.Zero(t, c.GetResourceGroup("rg1").Demand(2))
	c.PublishDataView(1, nil)
	c.PublishShard(id, nil)
	c.PublishNode(1, nil)
	require.Nil(t, c.GetCollection(1))
	require.Nil(t, c.GetNode(1))
	require.Nil(t, c.GetResourceGroup("rg1"))
}

func TestSuspendedReplicasFollowLoadConfig(t *testing.T) {
	c := New(nil)
	t.Cleanup(c.Close)
	cfg := cacheConfig(1, 10)
	cfg.Replicas = append(cfg.Replicas, &loadmgr.ReplicaAssignment{ReplicaID: 11, ResourceGroup: "rg1"})
	c.PublishLoadConfig(1, cfg, 1)
	c.PublishDataView(1, cacheData(1, cacheShard(1, 10).VChannel, 100))
	old := c.GetCollection(1)
	require.True(t, c.PublishReplicaActivity(old, map[int64]bool{10: false, 11: false}))
	c.PublishLoadConfig(1, cacheConfig(1, 11), 2)
	current := c.GetCollection(1)
	key := idKey(11)
	_, ok := current.suspended.get(key[:])
	require.True(t, ok)
	require.Equal(t, 1, current.suspended.len())
	require.False(t, c.PublishReplicaActivity(old, map[int64]bool{10: false, 11: true}))
	c.PublishLoadConfig(1, nil, 3)
	require.Zero(t, c.GetCollection(1).suspended.len())
	require.False(t, c.PublishReplicaActivity(current, map[int64]bool{11: false}))
	c.PublishLoadConfig(1, cacheConfig(1, 12), 4)
	require.False(t, c.PublishReplicaActivity(current, map[int64]bool{11: false}))
	require.Zero(t, c.GetCollection(1).suspended.len())
}

func TestSplitFamilyTargetDeduplicationLifecycle(t *testing.T) {
	c := New(nil)
	t.Cleanup(c.Close)
	for _, node := range []int64{1, 2} {
		c.PublishNode(node, &api.NodeInfo{NodeID: node, Alive: true, ResourceGroup: "rg1"})
	}
	c.PublishLoadConfig(1, cacheConfig(1, 10), 1)

	srcID := qviews.ShardID{ReplicaID: 10, VChannel: "by-dev-rootcoord-dml_0_1v0"}
	t1ID := qviews.ShardID{ReplicaID: 10, VChannel: "by-dev-rootcoord-dml_1_1v1"}
	t2ID := qviews.ShardID{ReplicaID: 10, VChannel: "by-dev-rootcoord-dml_2_1v2"}

	makeStats := func(node int64, sizes map[int64]int64) *coordview.ShardStats {
		segments := make(map[int64]*coordview.SegmentStats, len(sizes))
		assigns := make(map[int64]int64, len(sizes))
		var total int64
		for segID, sz := range sizes {
			segments[segID] = &coordview.SegmentStats{
				SegmentID:   segID,
				PartitionID: 1,
				LogicalSize: sz,
				Nodes:       map[int64]coordview.SegmentState{node: coordview.SegmentStateUp},
			}
			assigns[segID] = node
			total += sz
		}
		return &coordview.ShardStats{
			UpNodes:  []int64{node},
			Segments: segments,
			UpPlacement: &coordview.ViewPlacement{
				Assignments:    assigns,
				PartitionSizes: map[int64]map[int64]int64{1: {node: total}},
			},
		}
	}

	// Stage 1: S only with disjoint child subsets A={101: 400k} and B={102: 400k}.
	dv1 := api.PrepareCollectionDataView(&api.CollectionDataView{
		CollectionID: 1,
		DataVersion:  qviews.DataVersion{StreamingVersion: 1},
		Shards: []*api.ShardDataView{{
			VChannel: srcID.VChannel,
			Partitions: []*api.PartitionDataView{{
				PartitionID: 1,
				Segments: []*api.SegmentDataView{
					{SegmentID: 101, PartitionID: 1, LogicalSize: 400_000},
					{SegmentID: 102, PartitionID: 1, LogicalSize: 400_000},
				},
			}},
		}},
	})
	c.PublishDataView(1, dv1)
	c.PublishShard(srcID, makeStats(1, map[int64]int64{101: 400_000, 102: 400_000}))
	require.Equal(t, int64(800_000), c.GetNode(1).TargetSize())
	require.Equal(t, int64(800_000), c.GetCollection(1).ReplicaSize(10, 1))

	// Stage 2: S + prewarm T1 (A=101) + prewarm T2 (B=102) on Node 1 -> 1x (800k), not 2x (1.6M).
	prewarmSS := &viewpb.SplitSource{ParentVchannel: srcID.VChannel, SwitchTimetick: 0}
	dv2 := api.PrepareCollectionDataView(&api.CollectionDataView{
		CollectionID: 1,
		DataVersion:  qviews.DataVersion{StreamingVersion: 2},
		Shards: []*api.ShardDataView{
			{
				VChannel: srcID.VChannel,
				Partitions: []*api.PartitionDataView{{
					PartitionID: 1,
					Segments: []*api.SegmentDataView{
						{SegmentID: 101, PartitionID: 1, LogicalSize: 400_000},
						{SegmentID: 102, PartitionID: 1, LogicalSize: 400_000},
					},
				}},
			},
			{
				VChannel:    t1ID.VChannel,
				SplitSource: prewarmSS,
				Partitions: []*api.PartitionDataView{{
					PartitionID: 1,
					Segments:    []*api.SegmentDataView{{SegmentID: 101, PartitionID: 1, LogicalSize: 400_000}},
				}},
			},
			{
				VChannel:    t2ID.VChannel,
				SplitSource: prewarmSS,
				Partitions: []*api.PartitionDataView{{
					PartitionID: 1,
					Segments:    []*api.SegmentDataView{{SegmentID: 102, PartitionID: 1, LogicalSize: 400_000}},
				}},
			},
		},
	})
	c.PublishDataView(1, dv2)
	c.PublishShard(t1ID, makeStats(1, map[int64]int64{101: 400_000}))
	c.PublishShard(t2ID, makeStats(1, map[int64]int64{102: 400_000}))
	require.Equal(t, int64(800_000), c.GetNode(1).TargetSize())
	require.Equal(t, int64(800_000), c.GetCollection(1).ReplicaSize(10, 1))
	require.Equal(t, int64(800_000), c.GetNode(1).TargetContribution(srcID))
	require.Equal(t, int64(400_000), c.GetNode(1).TargetContribution(t1ID))
	require.Equal(t, int64(400_000), c.GetNode(1).TargetContribution(t2ID))
	require.Equal(t, map[int64]TargetSegment{101: {Node: 1, Size: 400_000}}, c.GetCollection(1).GetShard(t1ID).TargetSegments())

	// Also exercise 3-way shared segment upsert/removal across extra slice entries.
	c.PublishShard(srcID, makeStats(1, map[int64]int64{101: 400_000, 102: 400_000, 103: 100_000}))
	c.PublishShard(t1ID, makeStats(1, map[int64]int64{101: 400_000, 103: 100_000}))
	c.PublishShard(t2ID, makeStats(1, map[int64]int64{102: 400_000, 103: 100_000}))
	require.Equal(t, int64(900_000), c.GetNode(1).TargetSize())
	require.Equal(t, int64(900_000), c.GetCollection(1).ReplicaSize(10, 1))
	// Update middle extra entry and then remove 103 cleanly back to 800k.
	c.PublishShard(t1ID, makeStats(1, map[int64]int64{101: 400_000, 103: 100_000}))
	c.PublishShard(t1ID, makeStats(1, map[int64]int64{101: 400_000}))
	c.PublishShard(t2ID, makeStats(1, map[int64]int64{102: 400_000}))
	c.PublishShard(srcID, makeStats(1, map[int64]int64{101: 400_000, 102: 400_000}))
	require.Equal(t, int64(800_000), c.GetNode(1).TargetSize())
	require.Equal(t, int64(800_000), c.GetCollection(1).ReplicaSize(10, 1))

	// Stage 3: Switched T1/T2 + S draining (S removed from DataView while still resident in Cache).
	drainSS := &viewpb.SplitSource{ParentVchannel: srcID.VChannel, SwitchTimetick: 100}
	dv3 := api.PrepareCollectionDataView(&api.CollectionDataView{
		CollectionID: 1,
		DataVersion:  qviews.DataVersion{StreamingVersion: 3},
		Shards: []*api.ShardDataView{
			{
				VChannel:    t1ID.VChannel,
				SplitSource: drainSS,
				Partitions: []*api.PartitionDataView{{
					PartitionID: 1,
					Segments:    []*api.SegmentDataView{{SegmentID: 101, PartitionID: 1, LogicalSize: 400_000}},
				}},
			},
			{
				VChannel:    t2ID.VChannel,
				SplitSource: drainSS,
				Partitions: []*api.PartitionDataView{{
					PartitionID: 1,
					Segments:    []*api.SegmentDataView{{SegmentID: 102, PartitionID: 1, LogicalSize: 400_000}},
				}},
			},
		},
	})
	c.PublishDataView(1, dv3)
	require.Equal(t, int64(800_000), c.GetNode(1).TargetSize())
	require.Equal(t, int64(800_000), c.GetCollection(1).ReplicaSize(10, 1))

	// Stage 4: Release S during Draining -> T1 + T2's 1x contribution (800k) remains intact with zero drift.
	c.PublishShard(srcID, nil)
	require.Equal(t, int64(800_000), c.GetNode(1).TargetSize())
	require.Equal(t, int64(800_000), c.GetCollection(1).ReplicaSize(10, 1))

	// Stage 5: Post-drain T1/T2 (SplitSource == nil), followed by full release -> exact 0 with zero leak.
	dv4 := api.PrepareCollectionDataView(&api.CollectionDataView{
		CollectionID: 1,
		DataVersion:  qviews.DataVersion{StreamingVersion: 4},
		Shards: []*api.ShardDataView{
			{
				VChannel: t1ID.VChannel,
				Partitions: []*api.PartitionDataView{{
					PartitionID: 1,
					Segments:    []*api.SegmentDataView{{SegmentID: 101, PartitionID: 1, LogicalSize: 400_000}},
				}},
			},
			{
				VChannel: t2ID.VChannel,
				Partitions: []*api.PartitionDataView{{
					PartitionID: 1,
					Segments:    []*api.SegmentDataView{{SegmentID: 102, PartitionID: 1, LogicalSize: 400_000}},
				}},
			},
		},
	})
	c.PublishDataView(1, dv4)
	require.Equal(t, int64(800_000), c.GetNode(1).TargetSize())
	require.Equal(t, int64(800_000), c.GetCollection(1).ReplicaSize(10, 1))

	c.PublishShard(t1ID, nil)
	require.Equal(t, int64(400_000), c.GetNode(1).TargetSize())
	require.Equal(t, int64(400_000), c.GetCollection(1).ReplicaSize(10, 1))
	c.PublishShard(t2ID, nil)
	require.Zero(t, c.GetNode(1).TargetSize())
	require.Zero(t, c.GetCollection(1).ReplicaSize(10, 1))
}
