package balancer

import (
	"context"
	"fmt"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/views/coord/balancer/api"
	balancercache "github.com/milvus-io/milvus/internal/views/coord/balancer/cache"
	"github.com/milvus-io/milvus/internal/views/coord/coordview"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func cacheShard(collection, replica int64) qviews.ShardID {
	return qviews.ShardID{ReplicaID: replica, VChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", collection)}
}

func cacheData(collection int64, channel string, rows ...int64) *CollectionDataView {
	segments := make([]*SegmentDataView, 0, len(rows))
	for i, row := range rows {
		segments = append(segments, &SegmentDataView{SegmentID: collection*1000 + int64(i), PartitionID: 1, LogicalSize: row})
	}
	return api.PrepareCollectionDataView(&CollectionDataView{CollectionID: collection, DataVersion: qviews.DataVersion{StreamingVersion: 1}, Shards: []*ShardDataView{{VChannel: channel, Partitions: []*PartitionDataView{{PartitionID: 1, Segments: segments}}}}})
}

func cacheStats(segment, node, rows int64, state coordview.SegmentState, known bool) *coordview.ShardStats {
	stats := testShardStats(ver(1, 0, 1), 1, placement(segment, 1, node, state))
	stats.Segments[segment].LogicalSize, stats.Segments[segment].LostStats = rows, !known
	if state == coordview.SegmentStatePreparing || state == coordview.SegmentStateReady {
		withPreparingVersion(stats, ver(1, 0, 2))
	}
	if known {
		withSegmentRows(stats, map[int64]int64{segment: rows})
	}
	return stats
}

func TestPlanningPinsEligibilityAcrossAccountingRefresh(t *testing.T) {
	c := newTestCache(cfgFor(1, 10, nil, nil))
	t.Cleanup(c.Close)
	node := &NodeInfo{NodeID: 2, Alive: true, ResourceGroup: "rg1", Generation: 7}
	c.PublishNode(2, node)
	p := newPlanningContext(c)
	before := p.GetNode(2)
	c.PublishNode(2, node)
	publishBackgroundRows(c, map[int64]int64{2: 99})
	p.refreshTargetInputs()
	require.NotSame(t, before, p.GetNode(2))
	require.True(t, before.SameEligibility(p.GetNode(2)))
	require.EqualValues(t, 99, p.GetNode(2).Info().UpLogicalSize)
	node.Generation++
	c.PublishNode(2, node)
	p.refreshTargetInputs()
	require.True(t, before.SameEligibility(p.GetNode(2)))
	require.False(t, before.SameEligibility(c.GetNode(2)))
	require.True(t, c.GetNode(2).EligibleFor("rg1"))
	c.PublishNode(2, nil)
	require.Equal(t, "rg1", c.GetNode(2).Info().ResourceGroup)
	require.False(t, c.GetNode(2).EligibleFor("rg1"))
	c.PublishNode(2, node)
	require.False(t, before.SameEligibility(c.GetNode(2)))
}

func TestPlanningPinsNodeContributionAlongsideTotal(t *testing.T) {
	c := balancercache.New(nil)
	shard := cacheShard(1, 10)
	c.PublishLoadConfig(1, cfgFor(1, 10, []int64{1}, nil), 1)
	c.PublishDataView(1, cacheData(1, shard.VChannel, 100))
	c.PublishNode(1, &NodeInfo{NodeID: 1, Alive: true, ResourceGroup: "rg1"})
	c.PublishShard(shard, cacheStats(1000, 1, 100, coordview.SegmentStateUp, true))
	p := newPlanningContext(c)
	c.PublishShard(shard, cacheStats(1000, 1, 40, coordview.SegmentStateReady, true))
	// The collection is first read after the node baseline was acquired.
	require.Equal(t, int64(40), p.GetShardStats(shard).Segments[1000].LogicalSize)
	require.Equal(t, int64(100), p.CurrentSize(shard)[1])
	projected := initialProjectedRows(p.nodes)
	subtractRows(projected, p.CurrentSize(shard))
	require.Zero(t, projected[1])
	// The collection has a newer contribution than the pinned node. Each
	// objective must subtract the contribution from its own aggregate version.
	p.targets[10] = []int64{1}

	ctx := newAllocationContext(p, shard, map[int64]int64{1: 0}, []*SegmentDataView{{SegmentID: 1000, PartitionID: 1, LogicalSize: 100}}, 0)
	require.Zero(t, ctx.collectionBase[1])
	p.acceptRows(shard, map[int64]int64{1: 50})
	require.Equal(t, int64(10), p.replicaDelta[10][1])
	old := p.GetCollection(1)
	c.PublishDataView(1, cacheData(1, shard.VChannel, 200))
	require.Same(t, old, p.GetCollection(1))
	require.Equal(t, int64(100), p.DataViewForShard(shard).LogicalSize)
	require.Equal(t, []int64{1}, p.CandidateNodes("rg1"))
	c.PublishNode(1, &NodeInfo{NodeID: 1, Alive: true, ResourceGroup: "rg2"})
	require.Equal(t, []int64{1}, p.CandidateNodes("rg1"), "candidate inputs are fixed within a batch")
	require.Empty(t, newPlanningContext(c).CandidateNodes("rg1"))
}

func TestCacheNodeAndResourceGroupScopes(t *testing.T) {
	c := balancercache.New(nil)
	a, b := cacheShard(1, 10), cacheShard(2, 20)
	cfgA, cfgB := cfgFor(1, 10, []int64{1}, nil), cfgFor(2, 20, []int64{1}, nil)
	cfgB.Replicas[0].ResourceGroup = "rg2"
	c.PublishLoadConfig(1, cfgA, 1)
	c.PublishLoadConfig(2, cfgB, 1)
	c.PublishDataView(1, cacheData(1, a.VChannel, 0))
	c.PublishDataView(2, cacheData(2, b.VChannel, 10))
	var events []TriggerScope
	c.SetNotifier(func(event TriggerScope) { events = append(events, event) })
	c.PublishNode(1, &NodeInfo{NodeID: 1, Alive: true, ResourceGroup: "rg1"})
	require.Contains(t, events[len(events)-1].DirtyResourceGroups, "rg1", "scale-out must reach collections without placements")
	c.PublishShard(a, cacheStats(1000, 1, 0, coordview.SegmentStateUp, true))
	require.Contains(t, discoveredIDs(c, TriggerScope{DirtyNodes: []int64{1}}), a)
	c.PublishNode(1, &NodeInfo{NodeID: 1, Alive: true, ResourceGroup: "rg2"})
	require.ElementsMatch(t, []string{"rg1", "rg2"}, events[len(events)-1].DirtyResourceGroups)
	c.PublishNode(1, &NodeInfo{NodeID: 1, Alive: true, Stopping: true, ResourceGroup: "rg2"})
	require.Contains(t, events[len(events)-1].DirtyNodes, int64(1))
	require.Empty(t, newPlanningContext(c).CandidateNodes("rg2"))
	require.ElementsMatch(t, []qviews.ShardID{a, b}, discoveredIDs(c, TriggerScope{DirtyCollections: []int64{1, 2}}))
}

func TestCacheControllerReadinessAndRetry(t *testing.T) {
	c := balancercache.New(nil)
	registry := emptyRegistry(t)
	controller := NewDefaultBalancer(c, registry, nil, nil)
	controller.Trigger()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, controller.Reconcile(ctx), context.Canceled)
	require.True(t, takeScanRequest(controller), "cancellation must not consume pending work")
	c.MarkReady()
	require.NoError(t, controller.Reconcile(t.Context()))
	shard := cacheShard(1, 10)
	c.PublishLoadConfig(1, cfgFor(1, 10, []int64{1}, nil), 1)
	c.PublishNode(1, &NodeInfo{NodeID: 1, Alive: true, ResourceGroup: "rg1"})
	// Active desired with missing DataView retries allocation once available.
	controller.Trigger(TriggerScope{DirtyShards: []qviews.ShardID{shard}})
	require.Error(t, controller.Reconcile(t.Context()))

	c.PublishDataView(1, cacheData(1, shard.VChannel, 10))
	c.PublishNode(1, &NodeInfo{NodeID: 1, Alive: true, ResourceGroup: "rg1"})
	failure := mockey.Mock((*coordview.ShardViewManager).AddPreparing).Return(merr.WrapErrServiceUnavailableMsg("test unavailable version")).Build()
	require.Error(t, controller.Reconcile(t.Context()))
	failure.UnPatch()

	controller.Trigger(TriggerScope{DirtyShards: []qviews.ShardID{shard}})
	require.NoError(t, controller.Reconcile(t.Context()))
}

func BenchmarkCacheScanBatchPlan(b *testing.B) {
	for _, scenario := range []struct {
		name                  string
		collections, segments int
	}{{"large_collection", 1, 10000}, {"many_collections", 1000, 10}} {
		b.Run(scenario.name, func(b *testing.B) {
			c := balancercache.New(policyTestConfig())
			for id := int64(1); id <= 8; id++ {
				c.PublishNode(id, &NodeInfo{NodeID: id, Alive: true, ResourceGroup: "rg1"})
			}
			rows := make([]int64, scenario.segments)
			for i := range rows {
				rows[i] = 1000
			}
			for id := int64(1); id <= int64(scenario.collections); id++ {
				shard := cacheShard(id, id*10)
				c.PublishLoadConfig(id, cfgFor(id, id*10, []int64{1}, nil), 1)
				c.PublishDataView(id, cacheData(id, shard.VChannel, rows...))
			}
			p := NewDefaultBalancePolicy()
			controller := NewDefaultBalancer(c, nil, p, nil)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				reader := newPlanningContext(c)
				for slice := range controller.discover(TriggerScope{NodeChanged: true}) {
					p.Plan(reader, slice.ids)
					break
				}
			}
		})
	}
}

func TestPlanningContextPinsAbsenceAndResolvesReplicaBinding(t *testing.T) {
	c := balancercache.New(nil)
	p := newPlanningContext(c)
	shard := cacheShard(1, 10)
	require.Nil(t, p.GetCollection(1))
	require.Zero(t, p.ConfigVersion(1))
	c.PublishLoadConfig(1, cfgFor(1, 10, []int64{1}, nil), 1)
	require.Nil(t, p.ConfigForShard(shard), "an absent collection is also pinned for this batch")
	fresh := newPlanningContext(c)
	require.Equal(t, uint64(1), fresh.ConfigVersion(1))
	// A channel without an encoded collection ID resolves through its replica.
	short := qviews.ShardID{ReplicaID: 10, VChannel: "short-channel"}
	c.PublishNode(1, &NodeInfo{NodeID: 1, Alive: true, ResourceGroup: "rg1"})
	c.PublishShard(short, cacheStats(100, 1, 42, coordview.SegmentStateUp, true))
	next := newPlanningContext(c)
	require.Equal(t, int64(1), next.ConfigForShard(short).CollectionID)
	require.Equal(t, int64(42), next.CurrentSize(short)[1])
	require.NotNil(t, next.GetShardStats(short))
	short.ReplicaID = 999
	require.Nil(t, next.ConfigForShard(short))
	require.Nil(t, next.GetShardStats(short))
}
