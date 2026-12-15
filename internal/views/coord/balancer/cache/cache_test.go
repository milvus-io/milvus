package cache

import (
	"fmt"
	"runtime"
	"sync"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/views/coord/balancer/api"
	"github.com/milvus-io/milvus/internal/views/coord/coordview"
	"github.com/milvus-io/milvus/internal/views/coord/loadmgr"
	"github.com/milvus-io/milvus/internal/views/qviews"
)

func cacheShard(collection, replica int64) qviews.ShardID {
	return qviews.ShardID{ReplicaID: replica, VChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", collection)}
}

func cacheData(collection int64, channel string, rows ...int64) *api.CollectionDataView {
	segments := make([]*api.SegmentDataView, 0, len(rows))
	for i, row := range rows {
		segments = append(segments, &api.SegmentDataView{SegmentID: collection*1000 + int64(i), PartitionID: 1, LogicalSize: row})
	}
	return api.PrepareCollectionDataView(&api.CollectionDataView{CollectionID: collection, DataVersion: qviews.DataVersion{StreamingVersion: 1}, Shards: []*api.ShardDataView{{VChannel: channel, Partitions: []*api.PartitionDataView{{PartitionID: 1, Segments: segments}}}}})
}

func cacheStats(segment, node, rows int64, state coordview.SegmentState, known bool) *coordview.ShardStats {
	return &coordview.ShardStats{Segments: map[int64]*coordview.SegmentStats{segment: {SegmentID: segment, PartitionID: 1, LogicalSize: rows, LostStats: !known, Nodes: map[int64]coordview.SegmentState{node: state}}}}
}

func TestRetiringShardProgressDoesNotRequestAnotherBalance(t *testing.T) {
	for _, source := range []string{"up", "preparing"} {
		for _, intent := range []string{"released", "replica_removed", "loaded"} {
			t.Run(source+"/"+intent, func(t *testing.T) {
				c := New(nil)
				shard := cacheShard(1, 10)
				c.PublishLoadConfig(1, cacheConfig(1, 10), 1)
				version := &qviews.QueryViewVersion{DataVersion: qviews.DataVersion{StreamingVersion: 1}, QueryVersion: 1}
				before := cacheStats(1000, 1, 100, coordview.SegmentStateUp, true)
				if source == "up" {
					before.UpVersion = version
				} else {
					before.PreparingVersion = version
				}
				c.PublishShard(shard, before)
				var scopes []api.TriggerScope
				c.SetNotifier(func(scope api.TriggerScope) { scopes = append(scopes, scope) })
				switch intent {
				case "released":
					c.PublishLoadConfig(1, nil, 2)
				case "replica_removed":
					c.PublishLoadConfig(1, cacheConfig(1, 20), 2)
				default:
					c.PublishLoadConfig(1, cacheConfig(1, 10), 2)
				}
				require.Len(t, scopes, 1, "intent changes still request collection reconciliation")
				require.Equal(t, []int64{1}, scopes[0].DirtyCollections)
				scopes = nil

				down := cacheStats(1000, 1, 100, coordview.SegmentStateReady, true)
				c.PublishShard(shard, down)
				require.Same(t, down, c.GetCollection(1).GetShard(shard).Stats())
				require.Zero(t, c.GetNode(1).Info().UpLogicalSize, "accounting must advance even without notification")
				if intent == "loaded" {
					require.Len(t, scopes, 1, "desired shards must still request replacement on view loss")
				} else {
					require.Empty(t, scopes, "the manager and syncer already own teardown")
				}
				scopes = nil

				// A late serving/preparing publication must still trigger cleanup.
				c.PublishShard(shard, before)
				require.Len(t, scopes, 1)
				require.Equal(t, []qviews.ShardID{shard}, scopes[0].DirtyShards)
				scopes = nil
				c.PublishShard(shard, nil)
				require.Len(t, scopes, 1, "final removal retains its notification")
			})
		}
	}
}

func TestRecoveredResidualShardStillRequestsRelease(t *testing.T) {
	c := New(nil)
	shard := cacheShard(1, 10)
	var scopes []api.TriggerScope
	c.SetNotifier(func(scope api.TriggerScope) { scopes = append(scopes, scope) })
	c.PublishShard(shard, cacheStats(1000, 1, 100, coordview.SegmentStateReady, true))
	require.Len(t, scopes, 1, "initial recovery publication must not be mistaken for teardown progress")
	require.Equal(t, []qviews.ShardID{shard}, scopes[0].DirtyShards)
}

func TestCacheImmutablePublicationAndFallback(t *testing.T) {
	c := New(nil)
	shard := cacheShard(1, 10)
	cfg := cacheConfig(1, 10)
	c.PublishLoadConfig(1, cfg, 1)
	data := cacheData(1, shard.VChannel, 100, 0)
	c.PublishDataView(1, data)
	c.PublishNode(1, &api.NodeInfo{NodeID: 1, Alive: true, ResourceGroup: cfg.Replicas[0].ResourceGroup})
	stats := cacheStats(1000, 1, 0, coordview.SegmentStateUp, false)
	c.PublishShard(shard, stats)
	before := c.GetCollection(1)
	node := c.GetNode(1)
	require.Equal(t, int64(100), node.Info().UpLogicalSize)
	require.Equal(t, int64(100), node.Contribution(shard).UpLogicalSize)
	require.Equal(t, int64(100), data.Shards[0].LogicalSize)
	require.Equal(t, 2, data.Shards[0].SegmentCount)
	c.PublishShard(shard, stats)
	require.Same(t, node, c.GetNode(1), "duplicate publication preserves the immutable object")
	c.PublishShard(shard, cacheStats(1000, 1, 0, coordview.SegmentStateReady, true))
	require.Zero(t, c.GetNode(1).Info().PendingLogicalSize, "published zero must not use historical fallback")
	require.Equal(t, int64(100), node.Info().UpLogicalSize, "retained readers remain immutable")
	require.Same(t, data, c.GetCollection(1).DataView())
	require.Same(t, stats, before.GetShard(shard).Stats())
	c.PublishShard(shard, cacheStats(1000, 1, 0, coordview.SegmentStatePreparing, false))
	c.PublishDataView(1, cacheData(1, shard.VChannel))
	require.Equal(t, int64(100), c.GetNode(1).Info().PendingLogicalSize, "resident old membership retains fallback")
	c.PublishLoadConfig(1, nil, 2)
	require.NotNil(t, c.GetCollection(1).GetShard(shard), "desired removal preserves cleanup scope")
	var resident []qviews.ShardID
	c.GetCollection(1).RangeShards(func(s *ShardEntry) bool { resident = append(resident, s.ID()); return true })
	require.Contains(t, resident, shard)
	c.PublishDataView(1, nil)
	c.PublishNode(1, nil)
	require.NotNil(t, c.GetNode(1), "lost node retains placement accounting")
	c.PublishShard(shard, nil)
	require.Nil(t, c.GetCollection(1))
	require.Nil(t, c.GetNode(1))
	_, ok := c.CollectionForReplica(10)
	require.False(t, ok)
}

func TestCacheLateDataViewRefreshesOnlyUnknownFootprints(t *testing.T) {
	c := New(nil)
	shard := cacheShard(1, 10)
	c.PublishShard(shard, cacheStats(1000, 1, 0, coordview.SegmentStateReady, false))
	require.Zero(t, c.GetNode(1).Info().PendingLogicalSize)
	c.PublishDataView(1, cacheData(1, shard.VChannel, 42))
	require.Equal(t, int64(42), c.GetNode(1).Info().PendingLogicalSize)
	c.PublishShard(shard, cacheStats(1000, 1, 7, coordview.SegmentStateUp, true))
	c.PublishDataView(1, cacheData(1, shard.VChannel, 99))
	require.Equal(t, int64(7), c.GetNode(1).Info().UpLogicalSize)
}

func TestInitialShardPublicationRetainsStoppingUpdate(t *testing.T) {
	const (
		upNode        int64 = 1
		preparingNode int64 = 2
		segment       int64 = 1000
		rows          int64 = 100
	)
	c := New(nil)
	shard := cacheShard(1, 10)
	c.PublishNode(upNode, &api.NodeInfo{NodeID: upNode, Alive: true, ResourceGroup: "rg1"})
	c.PublishNode(preparingNode, &api.NodeInfo{NodeID: preparingNode, Alive: true, ResourceGroup: "rg1"})
	c.PublishLoadConfig(1, cacheConfig(1, 10), 1)
	stats := cacheStats(segment, upNode, rows, coordview.SegmentStateUp, true)
	stats.Segments[segment].Nodes[preparingNode] = coordview.SegmentStatePreparing
	stats.UpNodes = []int64{upNode}
	stats.UpPlacement = &coordview.ViewPlacement{
		Assignments:    map[int64]int64{segment: upNode},
		PartitionSizes: map[int64]map[int64]int64{1: {upNode: rows}},
	}
	stats.PreparingNodes = []int64{preparingNode}
	stats.PreparingPlacement = &coordview.ViewPlacement{
		Assignments:    map[int64]int64{segment: preparingNode},
		PartitionSizes: map[int64]map[int64]int64{1: {preparingNode: rows}},
	}

	targetSelected := make(chan *coordview.ViewPlacement)
	finishPublication := make(chan struct{})
	var replaceTarget func(*Cache, *CollectionEntry, qviews.ShardID, *ShardEntry, *ShardEntry, map[int64]int64)
	defer mockey.Mock((*Cache).replaceTarget).Origin(&replaceTarget).To(
		func(cache *Cache, entry *CollectionEntry, id qviews.ShardID, old, next *ShardEntry, fallback map[int64]int64) {
			replaceTarget(cache, entry, id, old, next, fallback)
			targetSelected <- next.Target()
			<-finishPublication
		},
	).Build().UnPatch()

	refreshWaiting := make(chan struct{})
	var lockCollection func(*Cache, int64) *collectionSlot
	defer mockey.Mock((*Cache).lockCollection).Origin(&lockCollection).To(
		func(cache *Cache, id int64) *collectionSlot {
			if cache.GetNode(preparingNode).Info().Stopping {
				close(refreshWaiting)
			}
			return lockCollection(cache, id)
		},
	).Build().UnPatch()

	shardPublished := make(chan struct{})
	go func() {
		defer close(shardPublished)
		c.PublishShard(shard, stats)
	}()
	initialTarget := <-targetSelected
	nodePublished := make(chan struct{})
	go func() {
		defer close(nodePublished)
		c.PublishNode(preparingNode, &api.NodeInfo{NodeID: preparingNode, Alive: true, Stopping: true, ResourceGroup: "rg1"})
	}()
	// Let the node update reach the collection lock or return before the shard is visible.
	select {
	case <-refreshWaiting:
	case <-nodePublished:
	}
	close(finishPublication)
	<-shardPublished
	<-nodePublished

	require.Same(t, stats.PreparingPlacement, initialTarget)
	require.Same(t, stats.UpPlacement, c.GetCollection(1).GetShard(shard).Target())
	require.Equal(t, rows, c.GetNode(upNode).TargetContribution(shard))
	require.Zero(t, c.GetNode(preparingNode).TargetContribution(shard))
}

func TestCacheConcurrentFieldsAndContributions(t *testing.T) {
	c := New(nil)
	c.PublishNode(1, &api.NodeInfo{NodeID: 1, Alive: true, ResourceGroup: "rg1"})
	var wg sync.WaitGroup
	for i := int64(1); i <= 16; i++ {
		wg.Add(1)
		go func(id int64) {
			defer wg.Done()
			shard := cacheShard(id, id*10)
			for j := 0; j < 30; j++ {
				c.PublishDataView(id, cacheData(id, shard.VChannel, id))
				c.PublishLoadConfig(id, cacheConfig(id, id*10), uint64(j+1))
				c.PublishShard(shard, cacheStats(id*1000, 1, id, coordview.SegmentStateUp, true))
				node := c.GetNode(1)
				var total int64
				node.RangeShards(func(shard qviews.ShardID) bool { total += node.Contribution(shard).UpLogicalSize; return true })
				if total != node.Info().UpLogicalSize {
					t.Errorf("inconsistent published node: %d != %d", total, node.Info().UpLogicalSize)
				}
			}
		}(i)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			c.PublishNode(1, &api.NodeInfo{NodeID: 1, Alive: true, Stopping: i%2 == 0, ResourceGroup: "rg1"})
		}
	}()
	wg.Wait()
	require.Equal(t, int64(136), c.GetNode(1).Info().UpLogicalSize)
	for i := int64(1); i <= 16; i++ {
		entry := c.GetCollection(i)
		require.NotNil(t, entry.LoadConfig())
		require.NotNil(t, entry.DataView())
		require.NotNil(t, entry.GetShard(cacheShard(i, i*10)))
	}
	// Concurrent writes to different fields of the same collection must merge.
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			c.PublishDataView(1, cacheData(1, cacheShard(1, 10).VChannel, int64(i)))
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			c.PublishLoadConfig(1, cacheConfig(1, 10), uint64(i+100))
		}
	}()
	wg.Wait()
	require.Equal(t, uint64(199), c.GetCollection(1).ConfigVersion())
	require.Equal(t, int64(99), c.GetCollection(1).DataView().Shards[0].LogicalSize)
}

func BenchmarkCacheGetCollection(b *testing.B) {
	c := New(nil)
	shard := cacheShard(1, 10)
	c.PublishDataView(1, cacheData(1, shard.VChannel, 1, 2, 3))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = c.GetCollection(1)
	}
}

func TestCacheRetainsReplicaUntilLastResidentShard(t *testing.T) {
	c := New(nil)
	a, b := cacheShard(1, 10), cacheShard(1, 10)
	b.VChannel = "by-dev-rootcoord-dml_0_1v1"
	c.PublishLoadConfig(1, cacheConfig(1, 10), 1)
	c.PublishShard(a, cacheStats(1000, 1, 10, coordview.SegmentStateUp, true))
	c.PublishShard(b, cacheStats(1001, 1, 20, coordview.SegmentStateUp, true))
	c.PublishLoadConfig(1, nil, 2)
	c.PublishShard(a, nil)
	id, ok := c.CollectionForReplica(10)
	require.True(t, ok)
	require.Equal(t, int64(1), id)
	c.PublishShard(b, nil)
	_, ok = c.CollectionForReplica(10)
	require.False(t, ok)
	require.Nil(t, c.GetCollection(1))
	require.Nil(t, c.GetNode(1))
	require.Empty(t, c.groups)
}

func BenchmarkCachePublishShard(b *testing.B) {
	for _, size := range []int{10, 1000, 10000} {
		b.Run(fmt.Sprintf("resident_shards_%d", size), func(b *testing.B) {
			c := New(nil)
			for i := 0; i < size; i++ {
				c.PublishShard(cacheShard(1, int64(i+1)), cacheStats(int64(i), 1, 1, coordview.SegmentStateUp, true))
			}
			id := cacheShard(1, 1)
			a, bStats := cacheStats(0, 1, 1, coordview.SegmentStateUp, true), cacheStats(0, 1, 2, coordview.SegmentStateUp, true)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if i%2 == 0 {
					c.PublishShard(id, a)
				} else {
					c.PublishShard(id, bStats)
				}
			}
		})
	}
}

func TestRetainedCacheVersionsShareUnchangedChildren(t *testing.T) {
	c := New(nil)
	for i := int64(1); i <= 10000; i++ {
		c.PublishShard(cacheShard(1, i), cacheStats(i, 1, 1, coordview.SegmentStateUp, true))
	}
	untouched := cacheShard(1, 9999)
	original := c.GetCollection(1).GetShard(untouched)
	retained := make([]*CollectionEntry, 0, 128)
	for i := int64(1); i <= 128; i++ {
		retained = append(retained, c.GetCollection(1))
		c.PublishShard(cacheShard(1, 1), cacheStats(1, 1, i, coordview.SegmentStateUp, true))
	}
	for _, entry := range retained {
		require.Same(t, original, entry.GetShard(untouched))
	}
	require.Equal(t, int64(1), retained[0].GetShard(cacheShard(1, 1)).Stats().Segments[1].LogicalSize)
	require.Equal(t, int64(128), c.GetNode(1).Contribution(cacheShard(1, 1)).UpLogicalSize)
}

func BenchmarkCacheRetainedVersions(b *testing.B) {
	c := New(nil)
	for i := int64(1); i <= 10000; i++ {
		c.PublishShard(cacheShard(1, i), cacheStats(i, 1, 1, coordview.SegmentStateUp, true))
	}
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	retained := make([]*CollectionEntry, 128)
	nodes := make([]*NodeEntry, 128)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for v := range retained {
			retained[v] = c.GetCollection(1)
			nodes[v] = c.GetNode(1)
			c.PublishShard(cacheShard(1, 1), cacheStats(1, 1, int64(v), coordview.SegmentStateUp, true))
		}
	}
	b.StopTimer()
	runtime.GC()
	runtime.ReadMemStats(&after)
	b.ReportMetric(float64(int64(after.HeapAlloc)-int64(before.HeapAlloc)), "retained_heap_B")
	runtime.KeepAlive(retained)
	runtime.KeepAlive(nodes)
	runtime.KeepAlive(c)
}

func cacheConfig(collection, replica int64) *loadmgr.LoadConfig {
	return &loadmgr.LoadConfig{CollectionID: collection, PartitionIDs: []int64{1}, Replicas: []*loadmgr.ReplicaAssignment{{ReplicaID: replica, ResourceGroup: "rg1"}}}
}
