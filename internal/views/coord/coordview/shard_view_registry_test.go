package coordview

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	viewsyncer "github.com/milvus-io/milvus/internal/views/coord/coordview/syncer"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
)

type immediateLostRecoverySyncer struct {
	lostCallbacks atomic.Int64
}

func (s *immediateLostRecoverySyncer) SyncViews(_ context.Context, group viewsyncer.SyncGroup) error {
	for _, views := range group.ViewsByNode {
		for _, view := range views {
			node, ok := view.View.WorkNode().(qviews.QueryNode)
			if !ok || view.OnQueryNodeLost == nil {
				continue
			}
			s.lostCallbacks.Add(1)
			view.OnQueryNodeLost(node)
		}
	}
	return nil
}

func (*immediateLostRecoverySyncer) Close() error { return nil }

// newTestRegistry builds a fresh (empty) registry via the recovery path with
// an empty catalog.
func newTestRegistry(t *testing.T, catalog *mockCatalog, s *mockSyncer) *ShardViewRegistry {
	t.Helper()
	reg, err := RecoverShardViewRegistryWithDataViews(context.Background(), catalog, s, stubDataViewRefProvider{})
	require.NoError(t, err)
	t.Cleanup(reg.Close)
	return reg
}

func TestRegistry_FlushesAcrossManagers(t *testing.T) {
	catalog := newMockCatalog()
	s := newMockSyncer()
	reg := newTestRegistry(t, catalog, s)

	shard1 := qviews.ShardID{ReplicaID: 1, VChannel: "v1"}
	shard2 := qviews.ShardID{ReplicaID: 1, VChannel: "v2"}
	batch := reg.Begin()
	require.NoError(t, reg.Ensure(shard1).AddPreparing(context.Background(), testBuilderForShard(1, shard1)))
	require.NoError(t, reg.Ensure(shard2).AddPreparing(context.Background(), testBuilderForShard(2, shard2)))
	assert.Zero(t, catalog.numSaveCalls())
	batch.Commit()
	require.NoError(t, reg.flushScheduler.Flush(context.Background()))

	assert.Equal(t, 1, catalog.numSaveCalls())
	assert.Len(t, catalog.saved, 2)
}

func TestRegistry_EmptyRecovery(t *testing.T) {
	reg := newTestRegistry(t, newMockCatalog(), newMockSyncer())
	assert.Empty(t, reg.Snapshot().StatsMap())
	assert.Nil(t, reg.Get(testShardID))
}

func TestRegistry_EnsureCreatesOnce(t *testing.T) {
	reg := newTestRegistry(t, newMockCatalog(), newMockSyncer())
	before := reg.Snapshot()

	mgr1 := reg.Ensure(testShardID)
	require.NotNil(t, mgr1)
	require.NotSame(t, before, reg.Snapshot())

	mgr2 := reg.Ensure(testShardID)
	assert.Same(t, mgr1, mgr2, "Ensure must return the same instance on repeat")

	assert.Len(t, reg.Snapshot().StatsMap(), 1)
}

func TestRegistry_RequestReleaseRemovesEmptyManager(t *testing.T) {
	reg := newTestRegistry(t, newMockCatalog(), newMockSyncer())
	manager := reg.Ensure(testShardID)

	require.NoError(t, manager.RequestRelease(context.Background()))

	assert.Nil(t, reg.Get(testShardID))
	assert.Empty(t, reg.ShardIDs())
	assert.NotContains(t, reg.Snapshot().StatsMap(), testShardID)
}

func TestRegistry_RemoveReleasedManagerDoesNotAccessManagerState(t *testing.T) {
	reg := newTestRegistry(t, newMockCatalog(), newMockSyncer())
	manager := reg.Ensure(testShardID)

	manager.mu.Lock()
	done := make(chan struct{})
	go func() {
		reg.removeReleasedManager(testShardID, manager)
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		manager.mu.Unlock()
		t.Fatal("registry removal accessed manager state")
	}
	manager.mu.Unlock()
	assert.Nil(t, reg.Get(testShardID))
}

func TestRegistry_RemovesManagerAfterLastViewDurablyDropped(t *testing.T) {
	catalog := newMockCatalog()
	s := newMockSyncer()
	reg := newTestRegistry(t, catalog, s)
	shardID := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_100v0"}
	version := testVersion(1, 1, 1)
	manager := reg.Ensure(shardID)

	require.NoError(t, manager.AddPreparing(context.Background(), testBuilderForShard(100, shardID)))
	require.NoError(t, reg.flushScheduler.Flush(context.Background()))
	simulateNodeResponse(t, s, testQN1, version, qviews.QueryViewStateReady)
	require.NoError(t, reg.flushScheduler.Flush(context.Background()))
	simulateNodeResponse(t, s, qviews.NewStreamingNodeFromVChannel(shardID.VChannel), version, qviews.QueryViewStateReady)
	require.NoError(t, reg.flushScheduler.Flush(context.Background()))
	simulateNodeResponse(t, s, qviews.NewStreamingNodeFromVChannel(shardID.VChannel), version, qviews.QueryViewStateUp)
	require.NoError(t, reg.flushScheduler.Flush(context.Background()))
	var removals atomic.Int64
	stop := reg.RegisterShardRemovalListener(100, func() { removals.Add(1) })
	defer stop()
	require.NoError(t, manager.RequestRelease(context.Background()))
	require.NoError(t, reg.flushScheduler.Flush(context.Background()))
	simulateNodeResponse(t, s, qviews.NewStreamingNodeFromVChannel(shardID.VChannel), version, qviews.QueryViewStateDown)
	require.NoError(t, reg.flushScheduler.Flush(context.Background()))
	simulateNodeResponse(t, s, qviews.NewStreamingNodeFromVChannel(shardID.VChannel), version, qviews.QueryViewStateDropped)
	require.NoError(t, reg.flushScheduler.Flush(context.Background()))
	require.Zero(t, removals.Load(), "the remaining QueryNode still needs cleanup")
	batch := reg.Begin()
	defer batch.Commit()
	simulateNodeResponse(t, s, testQN1, version, qviews.QueryViewStateDropped)
	require.Same(t, manager, reg.Get(shardID))
	require.Zero(t, removals.Load(), "node acknowledgements must not notify before durable deletion")
	batch.Commit()
	require.NoError(t, reg.flushScheduler.Flush(context.Background()))

	assert.Equal(t, int64(1), removals.Load())
	assert.Nil(t, reg.Get(shardID))
	assert.Empty(t, reg.ShardIDs())
	assert.Empty(t, reg.CollectionShards(100))
	assert.NotContains(t, reg.Snapshot().StatsMap(), shardID)
	assert.NotSame(t, manager, reg.Ensure(shardID))
}

func TestRegistry_DoesNotRemoveReplacementManager(t *testing.T) {
	reg := newTestRegistry(t, newMockCatalog(), newMockSyncer())
	shardID := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_100v0"}
	oldManager := reg.Ensure(shardID)
	removals := 0
	stop := reg.RegisterShardRemovalListener(100, func() { removals++ })
	defer stop()
	replacement := newShardViewManager(context.Background(), shardID, reg.flushScheduler, nil, stubDataViewRefProvider{})
	replacement.SetStatsObserver(reg.onShardStatsChanged)
	replacement.setOnReleasedEmpty(reg.removeReleasedManager)

	reg.mu.Lock()
	reg.shards[shardID] = replacement
	reg.mu.Unlock()
	reg.removeReleasedManager(shardID, oldManager)

	assert.Same(t, replacement, reg.Get(shardID))
	assert.Zero(t, removals, "a stale manager must not publish removal of its replacement")
}

func TestRegistry_IgnoresStatsFromEvictedManager(t *testing.T) {
	reg := newTestRegistry(t, newMockCatalog(), newMockSyncer())
	shardID := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_100v0"}
	oldManager := reg.Ensure(shardID)
	replacement := newShardViewManager(context.Background(), shardID, reg.flushScheduler, nil, stubDataViewRefProvider{})
	replacement.SetStatsObserver(reg.onShardStatsChanged)
	replacement.setOnReleasedEmpty(reg.removeReleasedManager)

	reg.mu.Lock()
	reg.shards[shardID] = replacement
	reg.mu.Unlock()

	// A late stats publication from the evicted manager must not install its
	// stale placements into the slot now owned by the replacement.
	versionBefore := reg.version
	reg.onShardStatsChanged(shardID, oldManager, shardStatsForNodes(map[int64][]int64{101: {1}}))
	assert.Empty(t, reg.NodeShards(1))
	assert.Equal(t, versionBefore, reg.version)
	require.NotNil(t, reg.stats[shardID])
	assert.Empty(t, reg.stats[shardID].Segments)

	// The current manager's stats are still adopted.
	reg.onShardStatsChanged(shardID, replacement, shardStatsForNodes(map[int64][]int64{101: {1}}))
	assert.ElementsMatch(t, []qviews.ShardID{shardID}, reg.NodeShards(1))
}

func TestRegistry_RecoverWithPersistedViews(t *testing.T) {
	catalog := newMockCatalog()

	shardA := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_100v0"}
	shardB := qviews.ShardID{ReplicaID: 2, VChannel: "by-dev-rootcoord-dml_200v1"}

	viewA := buildTestViewWithVersion(1, 1, 1, 1)
	viewA.Meta.CollectionId = 100
	viewA.Meta.ReplicaId = shardA.ReplicaID
	viewA.Meta.Vchannel = shardA.VChannel

	viewB := buildTestViewWithVersion(2, 1, 1, 1)
	viewB.Meta.CollectionId = 200
	viewB.Meta.ReplicaId = shardB.ReplicaID
	viewB.Meta.Vchannel = shardB.VChannel

	// Seed the catalog by directly writing the persisted views.
	require.NoError(t, catalog.SaveQueryViews(context.Background(),
		[]*viewpb.QueryViewOfShard{viewA, viewB}))

	// But ListQueryViews is not wired via SaveQueryViews in mockCatalog:
	// we need to populate the listed views manually.
	catalog.listed = []*viewpb.QueryViewOfShard{viewA, viewB}

	reg, err := RecoverShardViewRegistryWithDataViews(context.Background(), catalog, newMockSyncer(), stubDataViewRefProvider{})
	require.NoError(t, err)
	t.Cleanup(reg.Close)

	assert.Len(t, reg.Snapshot().StatsMap(), 2)

	mgrA := reg.Get(shardA)
	require.NotNil(t, mgrA)

	mgrB := reg.Get(shardB)
	require.NotNil(t, mgrB)

	assert.ElementsMatch(t, []qviews.ShardID{shardA}, reg.CollectionShards(100))
	assert.ElementsMatch(t, []qviews.ShardID{shardB}, reg.CollectionShards(200))
	assert.ElementsMatch(t, []qviews.ShardID{shardA, shardB}, reg.NodeShards(1))
	assert.ElementsMatch(t, []qviews.ShardID{shardB}, reg.NodeShards(2))
}

func TestRegistry_RecoveryPublishesImmediateQueryNodeLoss(t *testing.T) {
	catalog := newMockCatalog()
	shardID := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_100v0"}
	view := buildTestViewWithVersion(1, 1, 1, 1)
	view.Meta.CollectionId = 100
	view.Meta.ReplicaId = shardID.ReplicaID
	view.Meta.Vchannel = shardID.VChannel

	segmentIDs := make([]int64, 50_000)
	for i := range segmentIDs {
		segmentIDs[i] = int64(10_000 + i)
	}
	view.QueryNode[0].Partitions[0].SegmentIds = segmentIDs
	catalog.listed = []*viewpb.QueryViewOfShard{view}
	s := &immediateLostRecoverySyncer{}

	reg, err := RecoverShardViewRegistryWithDataViews(context.Background(), catalog, s, stubDataViewRefProvider{})
	require.NoError(t, err)
	t.Cleanup(reg.Close)
	require.Equal(t, int64(1), s.lostCallbacks.Load())

	managerStats := reg.Get(shardID).Stats()
	registryStats := reg.SnapshotForShards([]qviews.ShardID{shardID}).StatsMap()[shardID]
	require.NotNil(t, registryStats)
	require.Nil(t, managerStats.PreparingVersion)
	require.Nil(t, registryStats.PreparingVersion)
	assert.Len(t, registryStats.Segments, len(managerStats.Segments))
	require.Contains(t, registryStats.Segments, segmentIDs[0])
	assert.Equal(t, SegmentStateUnrecoverable, registryStats.Segments[segmentIDs[0]].Nodes[1])
}

func TestRegistry_EnsureIndexesCollection(t *testing.T) {
	reg := newTestRegistry(t, newMockCatalog(), newMockSyncer())
	shardA := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_100v0"}
	shardB := qviews.ShardID{ReplicaID: 2, VChannel: "by-dev-rootcoord-dml_100v1"}
	invalid := qviews.ShardID{ReplicaID: 3, VChannel: "invalid-vchannel"}

	reg.Ensure(shardA)
	reg.Ensure(shardB)
	reg.Ensure(invalid)

	assert.ElementsMatch(t, []qviews.ShardID{shardA, shardB}, reg.CollectionShards(100))
	assert.Empty(t, reg.CollectionShards(0))
	assert.ElementsMatch(t, []qviews.ShardID{shardA, shardB, invalid}, reg.ShardIDs())
}

func TestRegistry_NodeIndexTracksStatsReplacement(t *testing.T) {
	reg := newTestRegistry(t, newMockCatalog(), newMockSyncer())
	shardID := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_100v0"}
	mgr := reg.Ensure(shardID)

	observed := make(chan struct{}, 1)
	reg.RegisterStatsObserver(func(_ qviews.ShardID, _ *ShardStats) {
		reg.NodeShards(1)
		observed <- struct{}{}
	})

	reg.onShardStatsChanged(shardID, mgr, shardStatsForNodes(map[int64][]int64{
		101: {1, 2},
		102: {1},
	}))
	assert.ElementsMatch(t, []qviews.ShardID{shardID}, reg.NodeShards(1))
	assert.ElementsMatch(t, []qviews.ShardID{shardID}, reg.NodeShards(2))
	assert.Len(t, reg.NodeShards(1), 1)
	<-observed

	reg.onShardStatsChanged(shardID, mgr, shardStatsForNodes(map[int64][]int64{103: {3}}))
	assert.Empty(t, reg.NodeShards(1))
	assert.Empty(t, reg.NodeShards(2))
	assert.ElementsMatch(t, []qviews.ShardID{shardID}, reg.NodeShards(3))
	<-observed

	reg.onShardStatsChanged(shardID, mgr, emptyShardStats())
	assert.Empty(t, reg.NodeShards(3))
	<-observed

	assert.NotPanics(t, func() {
		reg.onShardStatsChanged(shardID, mgr, nil)
	})
	assert.Empty(t, reg.NodeShards(3))
	<-observed
}

func TestRegistry_SnapshotForShards(t *testing.T) {
	reg := newTestRegistry(t, newMockCatalog(), newMockSyncer())
	shardA := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_100v0"}
	shardB := qviews.ShardID{ReplicaID: 2, VChannel: "by-dev-rootcoord-dml_200v0"}
	missing := qviews.ShardID{ReplicaID: 3, VChannel: "by-dev-rootcoord-dml_300v0"}
	mgrA := reg.Ensure(shardA)
	mgrB := reg.Ensure(shardB)
	statsA := shardStatsForNodes(map[int64][]int64{101: {1}})
	statsB := shardStatsForNodes(map[int64][]int64{201: {2}})
	reg.onShardStatsChanged(shardA, mgrA, statsA)
	reg.onShardStatsChanged(shardB, mgrB, statsB)

	resident := reg.Snapshot()
	updatedStatsA := shardStatsForNodes(map[int64][]int64{102: {3}})
	reg.onShardStatsChanged(shardA, mgrA, updatedStatsA)
	require.Same(t, resident, reg.snapshot)

	scoped := reg.SnapshotForShards([]qviews.ShardID{shardA, missing, shardA})
	require.Same(t, resident, reg.snapshot)
	assert.Equal(t, reg.version, scoped.Version())
	require.Len(t, scoped.StatsMap(), 1)
	assert.Same(t, updatedStatsA, scoped.StatsMap()[shardA])
	assert.NotContains(t, scoped.StatsMap(), missing)

	scoped.StatsMap()[shardB] = statsB
	next := reg.SnapshotForShards([]qviews.ShardID{shardA})
	assert.NotContains(t, next.StatsMap(), shardB)
	assert.Same(t, updatedStatsA, next.StatsMap()[shardA])
}

func TestRegistry_SnapshotStatsForMultipleShards(t *testing.T) {
	catalog := newMockCatalog()
	s := newMockSyncer()
	reg := newTestRegistry(t, catalog, s)

	shardA := qviews.ShardID{ReplicaID: 1, VChannel: "v0_c0"}
	shardB := qviews.ShardID{ReplicaID: 2, VChannel: "v0_c0"}

	// Add a Preparing view to shardA (with node 1, seg 1001).
	mgrA := reg.Ensure(shardA)
	bA := testBuilder(1, 1, 1)
	require.NoError(t, mgrA.AddPreparing(context.Background(), bA))

	// Add a Preparing view to shardB via a fresh builder that patches replica id.
	mgrB := reg.Ensure(shardB)
	bB := testBuilder(1, 1, 1)
	// Overwrite assignments and a fresh replicaID+vchannel via a custom builder.
	bB.SetAssignments(map[int64]map[int64][]int64{
		2: {10: {2001}},
	})
	require.NoError(t, mgrB.AddPreparing(context.Background(), bB))

	stats := reg.Snapshot().StatsMap()
	require.Len(t, stats, 2)
	require.NotNil(t, stats[shardA])
	require.NotNil(t, stats[shardB])

	// shardA has segment 1001 on node 1 only.
	assert.Equal(t, map[int64]SegmentState{1: SegmentStatePreparing}, stats[shardA].Segments[1001].Nodes)
	// shardB has segment 2001 on node 2 only.
	assert.Equal(t, map[int64]SegmentState{2: SegmentStatePreparing}, stats[shardB].Segments[2001].Nodes)
}

func TestRegistry_SnapshotLazilyRefreshesResidentSnapshot(t *testing.T) {
	catalog := newMockCatalog()
	s := newMockSyncer()
	reg := newTestRegistry(t, catalog, s)

	s1 := reg.Snapshot()
	require.Same(t, s1, reg.Snapshot())

	mgr := reg.Ensure(testShardID)
	require.Same(t, s1, reg.snapshot, "Ensure should only advance version and keep the cached snapshot stale")
	s2 := reg.Snapshot()
	require.NotSame(t, s1, s2)
	require.Same(t, s2, reg.Snapshot())
	assert.Contains(t, s2.StatsMap(), testShardID)

	b := testBuilder(1, 1, 1)
	b.SetAssignments(map[int64]map[int64][]int64{1: {10: {101}}})
	require.NoError(t, mgr.AddPreparing(context.Background(), b))
	require.Same(t, s2, reg.snapshot, "manager updates should not rebuild registry snapshot until Snapshot is requested")

	s3 := reg.Snapshot()
	require.NotSame(t, s2, s3)
	require.Same(t, s3, reg.Snapshot())
	assert.NotNil(t, s3.StatsMap()[testShardID].PreparingVersion)
	assert.Equal(t, map[int64]SegmentState{1: SegmentStatePreparing}, s3.StatsMap()[testShardID].Segments[101].Nodes)
}

func TestRegistry_SnapshotCoalescesMultipleManagerUpdates(t *testing.T) {
	catalog := newMockCatalog()
	s := newMockSyncer()
	reg := newTestRegistry(t, catalog, s)
	s1 := reg.Snapshot()

	shardA := qviews.ShardID{ReplicaID: 1, VChannel: "v0_c0"}
	shardB := qviews.ShardID{ReplicaID: 2, VChannel: "v0_c0"}

	mgrA := reg.Ensure(shardA)
	bA := testBuilder(1, 1, 1)
	bA.SetAssignments(map[int64]map[int64][]int64{1: {10: {101}}})
	require.NoError(t, mgrA.AddPreparing(context.Background(), bA))

	mgrB := reg.Ensure(shardB)
	bB := testBuilder(1, 1, 1)
	bB.SetAssignments(map[int64]map[int64][]int64{2: {10: {102}}})
	require.NoError(t, mgrB.AddPreparing(context.Background(), bB))

	require.Same(t, s1, reg.snapshot)
	s2 := reg.Snapshot()
	require.NotSame(t, s1, s2)
	assert.Equal(t, uint64(5), s2.Version())
	assert.Equal(t, map[int64]SegmentState{1: SegmentStatePreparing}, s2.StatsMap()[shardA].Segments[101].Nodes)
	assert.Equal(t, map[int64]SegmentState{2: SegmentStatePreparing}, s2.StatsMap()[shardB].Segments[102].Nodes)
	require.Same(t, s2, reg.Snapshot())
}

func TestRegistry_SnapshotSegmentNodeStates(t *testing.T) {
	catalog := newMockCatalog()
	s := newMockSyncer()
	reg := newTestRegistry(t, catalog, s)

	shardA := qviews.ShardID{ReplicaID: 1, VChannel: "v0_c0"}
	shardB := qviews.ShardID{ReplicaID: 2, VChannel: "v0_c0"}
	shardC := qviews.ShardID{ReplicaID: 3, VChannel: "v0_c0"}

	// shardA on node 1, shardB on node 2, shardC on both 1 and 2.
	mgrA := reg.Ensure(shardA)
	bA := testBuilder(1, 1, 1)
	bA.SetAssignments(map[int64]map[int64][]int64{1: {10: {101}}})
	require.NoError(t, mgrA.AddPreparing(context.Background(), bA))

	mgrB := reg.Ensure(shardB)
	bB := testBuilder(1, 1, 1)
	bB.SetAssignments(map[int64]map[int64][]int64{2: {10: {102}}})
	require.NoError(t, mgrB.AddPreparing(context.Background(), bB))

	mgrC := reg.Ensure(shardC)
	bC := testBuilder(1, 1, 1)
	bC.SetAssignments(map[int64]map[int64][]int64{
		1: {10: {103}},
		2: {10: {104}},
	})
	require.NoError(t, mgrC.AddPreparing(context.Background(), bC))

	snapshot := reg.Snapshot()
	stats := snapshot.StatsMap()
	assert.Equal(t, map[int64]SegmentState{1: SegmentStatePreparing}, stats[shardA].Segments[101].Nodes)
	assert.Equal(t, map[int64]SegmentState{2: SegmentStatePreparing}, stats[shardB].Segments[102].Nodes)
	assert.Equal(t, map[int64]SegmentState{1: SegmentStatePreparing}, stats[shardC].Segments[103].Nodes)
	assert.Equal(t, map[int64]SegmentState{2: SegmentStatePreparing}, stats[shardC].Segments[104].Nodes)
}

func shardStatsForNodes(segmentNodes map[int64][]int64) *ShardStats {
	stats := emptyShardStats()
	for segmentID, nodeIDs := range segmentNodes {
		nodes := make(map[int64]SegmentState, len(nodeIDs))
		for _, nodeID := range nodeIDs {
			nodes[nodeID] = SegmentStatePreparing
		}
		stats.Segments[segmentID] = &SegmentStats{
			SegmentID: segmentID,
			Nodes:     nodes,
		}
	}
	return stats
}

func TestRegistry_SnapshotForCollection(t *testing.T) {
	shardA := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_100v0"}
	shardB := qviews.ShardID{ReplicaID: 2, VChannel: shardA.VChannel}
	other := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_200v0"}
	statsA, statsB := &ShardStats{}, &ShardStats{}
	reg := &ShardViewRegistry{
		version:          1,
		stats:            map[qviews.ShardID]*ShardStats{shardA: statsA, other: {}},
		collectionShards: map[int64]map[qviews.ShardID]struct{}{100: {shardA: {}}, 200: {other: {}}},
	}
	first := reg.SnapshotForCollection(100)
	require.Equal(t, uint64(1), first.Version())
	require.Equal(t, map[qviews.ShardID]*ShardStats{shardA: statsA}, first.StatsMap())
	require.Empty(t, reg.SnapshotForCollection(300).StatsMap())
	reg.mu.Lock()
	reg.stats[shardB] = statsB
	reg.collectionShards[100][shardB] = struct{}{}
	delete(reg.stats, shardA)
	delete(reg.collectionShards[100], shardA)
	reg.version++
	reg.mu.Unlock()
	next := reg.SnapshotForCollection(100)
	require.Equal(t, uint64(2), next.Version())
	require.Equal(t, map[qviews.ShardID]*ShardStats{shardB: statsB}, next.StatsMap())
	require.Equal(t, map[qviews.ShardID]*ShardStats{shardA: statsA}, first.StatsMap(), "previous snapshot remains immutable")
}

func TestRecoverShardViewRegistryRebuildsReferences(t *testing.T) {
	catalog := newMockCatalog()
	view := buildTestViewWithVersion(1, 3, 1, 2)
	catalog.listed = []*viewpb.QueryViewOfShard{view}

	var acquired []qviews.DataVersion
	mockey.Mock((*stubDataViewRefProvider).Get).To(func(_ *stubDataViewRefProvider, _ context.Context, _ int64, version *viewpb.DataVersion) (qviews.DataViewRef, error) {
		acquired = append(acquired, qviews.FromProtoDataVersion(version))
		return stubDataViewRef{version: qviews.FromProtoDataVersion(version)}, nil
	}).Build()
	defer mockey.UnPatchAll()

	_, err := RecoverShardViewRegistryWithDataViews(context.Background(), catalog, newMockSyncer(), stubDataViewRefProvider{})
	require.NoError(t, err)
	require.Equal(t, []qviews.DataVersion{{StreamingVersion: 3, CompactVersion: 1}}, acquired)
}

func TestRecoverShardViewRegistryAllowsTerminalCleanup(t *testing.T) {
	catalog := newMockCatalog()
	view := buildTestViewWithVersion(1, 3, 1, 2)
	view.Meta.State = viewpb.QueryViewState_QueryViewStatePreparing
	catalog.listed = []*viewpb.QueryViewOfShard{view}

	// RefAt reports the referenced DataView version is gone (nil ref): the
	// recovered view must advance terminally, with no ref released.
	derefs := 0
	mockey.Mock((*stubDataViewRefProvider).Get).To(func(_ *stubDataViewRefProvider, _ context.Context, _ int64, _ *viewpb.DataVersion) (qviews.DataViewRef, error) {
		return nil, nil
	}).Build()
	mockey.Mock(stubDataViewRef.Deref).To(func(_ stubDataViewRef) { derefs++ }).Build()
	defer mockey.UnPatchAll()

	s := newMockSyncer()
	registry, err := RecoverShardViewRegistryWithDataViews(context.Background(), catalog, s, stubDataViewRefProvider{})
	require.NoError(t, err)
	manager := registry.Get(qviews.NewShardIDFromQVMeta(view.GetMeta()))
	require.NotNil(t, manager)
	manager.mu.Lock()
	require.Equal(t, qviews.QueryViewStateDropping, manager.views[testVersion(3, 1, 2)].State())
	manager.mu.Unlock()
	require.Zero(t, derefs)

	version := testVersion(3, 1, 2)
	simulateNodeResponse(t, s, testSN, version, qviews.QueryViewStateDropped)
	simulateNodeResponse(t, s, testQN1, version, qviews.QueryViewStateDropped)
	require.NoError(t, registry.flushScheduler.Flush(context.Background()))
	require.Nil(t, registry.Get(qviews.NewShardIDFromQVMeta(view.GetMeta())))
}

func TestRecoverShardViewRegistryRollsBackReferencesOnFailure(t *testing.T) {
	catalog := newMockCatalog()
	viewA := buildTestViewWithVersion(1, 3, 1, 1)
	viewA.Meta.ReplicaId = 1
	viewA.Meta.Vchannel = "v0"
	viewB := buildTestViewWithVersion(1, 4, 1, 1)
	viewB.Meta.ReplicaId = 2
	viewB.Meta.Vchannel = "v1"
	catalog.listed = []*viewpb.QueryViewOfShard{viewA, viewB}

	// Shards are recovered in map order. Fail the second acquisition so the
	// first acquired reference must be released regardless of that order.
	acquisitions := 0
	derefs := 0
	mockey.Mock((*stubDataViewRefProvider).Get).To(func(_ *stubDataViewRefProvider, _ context.Context, _ int64, version *viewpb.DataVersion) (qviews.DataViewRef, error) {
		acquisitions++
		if acquisitions == 2 {
			return nil, errors.New("recover failed")
		}
		return stubDataViewRef{version: qviews.FromProtoDataVersion(version)}, nil
	}).Build()
	mockey.Mock(stubDataViewRef.Deref).To(func(_ stubDataViewRef) { derefs++ }).Build()
	defer mockey.UnPatchAll()

	_, err := RecoverShardViewRegistryWithDataViews(context.Background(), catalog, newMockSyncer(), stubDataViewRefProvider{})
	require.EqualError(t, err, "recover failed")
	require.Equal(t, 2, acquisitions)
	require.Equal(t, 1, derefs)
}

func TestRegistryShardRemovalListener(t *testing.T) {
	reg := newTestRegistry(t, newMockCatalog(), newMockSyncer())
	shardID := qviews.ShardID{ReplicaID: 1, VChannel: "p_100v0"}
	first := reg.Ensure(shardID)
	other := reg.Ensure(qviews.ShardID{ReplicaID: 3, VChannel: "p_200v0"})
	removals, otherRemovals := 0, 0
	stop := reg.RegisterShardRemovalListener(100, func() { removals++ })
	defer stop()
	stopOther := reg.RegisterShardRemovalListener(200, func() { otherRemovals++ })
	defer stopOther()
	require.Zero(t, removals, "registration must not replay resident shards")
	require.Zero(t, otherRemovals)

	second := reg.Ensure(qviews.ShardID{ReplicaID: 2, VChannel: "p_100v0"})
	reg.onShardStatsChanged(shardID, first, emptyShardStats())
	require.Zero(t, removals, "creation and stats changes are not removal events")
	require.NoError(t, other.RequestRelease(t.Context()))
	require.Zero(t, removals, "another collection must not notify this listener")
	require.Equal(t, 1, otherRemovals)

	require.NoError(t, first.RequestRelease(t.Context()))
	require.Equal(t, 1, removals)
	require.NoError(t, first.RequestRelease(t.Context()))
	require.Equal(t, 1, removals, "repeated release must not repeat the removal event")
	require.NoError(t, second.RequestRelease(t.Context()))
	require.Equal(t, 2, removals, "each replica's final removal must notify")
	require.Equal(t, 1, otherRemovals)
}

func TestRegistryShardRemovalListenerUnsubscribe(t *testing.T) {
	reg := newTestRegistry(t, newMockCatalog(), newMockSyncer())
	shardID := qviews.ShardID{ReplicaID: 1, VChannel: "p_100v0"}
	manager := reg.Ensure(shardID)
	first, second, replacement := 0, 0, 0
	stopFirst := reg.RegisterShardRemovalListener(100, func() { first++ })
	defer stopFirst()
	stopSecond := reg.RegisterShardRemovalListener(100, func() { second++ })
	defer stopSecond()
	stopFirst()
	stopFirst()
	require.Len(t, reg.shardRemovalListeners[100], 1)
	require.NoError(t, manager.RequestRelease(t.Context()))
	require.Zero(t, first)
	require.Equal(t, 1, second, "unsubscribing one listener must preserve other waiters")
	stopSecond()
	require.Empty(t, reg.shardRemovalListeners, "empty collection buckets must be reclaimed")

	stopReplacement := reg.RegisterShardRemovalListener(100, func() { replacement++ })
	defer stopReplacement()
	stopSecond()
	require.NoError(t, reg.Ensure(shardID).RequestRelease(t.Context()))
	require.Equal(t, 1, replacement, "an old unsubscribe must not remove a new subscription")
	require.Equal(t, 1, second)
	stopReplacement()
	require.Empty(t, reg.shardRemovalListeners)
}

func TestRegistryShardRemovalListenerConcurrent(t *testing.T) {
	reg := newTestRegistry(t, newMockCatalog(), newMockSyncer())
	const shards = 32
	managers := make([]*ShardViewManager, shards)
	for i := range managers {
		managers[i] = reg.Ensure(qviews.ShardID{ReplicaID: int64(i + 1), VChannel: "p_100v0"})
	}
	var removals atomic.Int64
	stop := reg.RegisterShardRemovalListener(100, func() { removals.Add(1) })
	defer stop()
	start := make(chan struct{})
	var workers sync.WaitGroup
	for _, manager := range managers {
		workers.Add(2)
		go func() {
			defer workers.Done()
			<-start
			assert.NoError(t, manager.RequestRelease(t.Context()))
		}()
		go func() {
			defer workers.Done()
			<-start
			unsubscribe := reg.RegisterShardRemovalListener(100, func() {})
			unsubscribe()
			unsubscribe()
		}()
	}
	close(start)
	workers.Wait()
	require.Equal(t, int64(shards), removals.Load())
	require.Empty(t, reg.CollectionShards(100))
	stop()
	require.Empty(t, reg.shardRemovalListeners)
}

func TestRegistryPublicationReplayRejectsRetiredManager(t *testing.T) {
	reg := newTestRegistry(t, newMockCatalog(), newMockSyncer())
	old := reg.Ensure(testShardID)
	var published []*ShardStats
	stop := reg.RegisterPublicationListener(func(id qviews.ShardID, stats *ShardStats) {
		require.Equal(t, testShardID, id)
		published = append(published, stats)
	})
	require.Len(t, published, 1)
	callback := func(id qviews.ShardID, stats *ShardStats) { reg.onShardStatsChanged(id, old, stats) }
	require.NoError(t, old.RequestRelease(context.Background()))
	require.Len(t, published, 3)
	require.Nil(t, published[2])
	replacement := reg.Ensure(testShardID)
	require.Len(t, published, 4)
	require.NotSame(t, old, replacement)
	callback(testShardID, &ShardStats{})
	require.Len(t, published, 4, "late callback must not overwrite replacement")
	stop()
	require.NoError(t, replacement.RequestRelease(context.Background()))
	require.Len(t, published, 4)
}

func TestRegistry_LoadedSegmentsOnNode(t *testing.T) {
	shardA := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_100v0"}
	shardB := qviews.ShardID{ReplicaID: 2, VChannel: shardA.VChannel}
	reg := &ShardViewRegistry{
		stats: map[qviews.ShardID]*ShardStats{
			shardA: {Segments: map[int64]*SegmentStats{
				1: {Nodes: map[int64]SegmentState{10: SegmentStateUp}},
				2: {Nodes: map[int64]SegmentState{10: SegmentStateReady}},
				3: {Nodes: map[int64]SegmentState{10: SegmentStatePreparing}},
				4: {Nodes: map[int64]SegmentState{10: SegmentStateUnrecoverable}},
				5: {Nodes: map[int64]SegmentState{20: SegmentStateUp}},
			}},
			shardB: {Segments: map[int64]*SegmentStats{
				1: {Nodes: map[int64]SegmentState{10: SegmentStateReady}},
			}},
		},
		nodeShards: map[int64]map[qviews.ShardID]struct{}{10: {shardA: {}, shardB: {}}, 20: {shardA: {}}},
	}
	require.ElementsMatch(t, []int64{1, 2}, reg.LoadedSegmentsOnNode(10))
	require.Equal(t, []int64{5}, reg.LoadedSegmentsOnNode(20))
	require.Empty(t, reg.LoadedSegmentsOnNode(30))
	// Removing the last reported resource must not leave a phantom segment.
	delete(reg.stats[shardA].Segments, 2)
	require.Equal(t, []int64{1}, reg.LoadedSegmentsOnNode(10))
}

func TestRegistry_CollectionIDsFollowResidentManagers(t *testing.T) {
	reg := newTestRegistry(t, newMockCatalog(), newMockSyncer())
	shardA := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_100v0"}
	shardB := qviews.ShardID{ReplicaID: 2, VChannel: shardA.VChannel}
	a, b := reg.Ensure(shardA), reg.Ensure(shardB)
	ids := reg.CollectionIDs()
	require.Equal(t, []int64{100}, ids)
	require.NoError(t, a.RequestRelease(context.Background()))
	require.Equal(t, []int64{100}, reg.CollectionIDs())
	require.NoError(t, b.RequestRelease(context.Background()))
	require.Empty(t, reg.CollectionIDs())
	require.Equal(t, []int64{100}, ids)
}

func TestRegistry_HasActiveViewForPartition(t *testing.T) {
	const (
		collID = testCollectionID
		p1     = int64(10)
		p2     = int64(20)
		v1     = uint64(101)
		v2     = uint64(102)
	)
	versionHasPartition := func(partID int64) func(uint64) bool {
		return func(version uint64) bool {
			switch version {
			case v1:
				return partID == p1 || partID == p2
			case v2:
				return partID == p1
			default:
				return false
			}
		}
	}
	makeBuilder := func(replicaID int64, vchannel string, sv int64, partID int64, segID int64, loadVer uint64) *qviews.QueryViewAtCoordBuilder {
		b := qviews.NewQueryViewAtCoordBuilder(replicaID, &viewpb.DataViewOfCollection{
			CollectionId: collID,
			DataVersion:  &viewpb.DataVersion{StreamingVersion: sv},
			Shards: []*viewpb.DataViewOfShard{{
				Vchannel:   vchannel,
				Partitions: []*viewpb.DataViewOfPartition{{PartitionId: partID, SegmentIds: []int64{segID}}},
			}},
		}, vchannel).
			SetAssignments(map[int64]map[int64][]int64{testQN1.ID: {partID: {segID}}})
		if loadVer != 0 {
			b.SetLoadInfoVersion(loadVer)
		}
		return b
	}
	driveToUp := func(t *testing.T, reg *ShardViewRegistry, transport *mockSyncer, shard qviews.ShardID, ver qviews.QueryViewVersion) {
		t.Helper()
		sn := qviews.StreamingNode{PChannel: funcutil.ToPhysicalChannel(shard.VChannel)}
		cbQN := transport.findOnSyncResponse(testQN1, ver)
		require.NotNil(t, cbQN)
		cbQN(qviews.NewQueryViewAtQueryNode(&viewpb.QueryViewMeta{
			CollectionId: collID, ReplicaId: shard.ReplicaID, Vchannel: shard.VChannel,
			Version: ver.IntoProto(), State: viewpb.QueryViewState_QueryViewStateReady,
		}, &viewpb.QueryViewOfQueryNode{NodeId: testQN1.ID}))
		cbSN := transport.findOnSyncResponse(sn, ver)
		require.NotNil(t, cbSN)
		cbSN(qviews.NewQueryViewAtStreamingNode(&viewpb.QueryViewMeta{
			CollectionId: collID, ReplicaId: shard.ReplicaID, Vchannel: shard.VChannel,
			Version: ver.IntoProto(), State: viewpb.QueryViewState_QueryViewStateReady,
		}, &viewpb.QueryViewOfStreamingNode{}))
		require.NoError(t, reg.flushScheduler.Flush(t.Context()))
		cbSN = transport.findOnSyncResponse(sn, ver)
		require.NotNil(t, cbSN)
		cbSN(qviews.NewQueryViewAtStreamingNode(&viewpb.QueryViewMeta{
			CollectionId: collID, ReplicaId: shard.ReplicaID, Vchannel: shard.VChannel,
			Version: ver.IntoProto(), State: viewpb.QueryViewState_QueryViewStateUp,
		}, &viewpb.QueryViewOfStreamingNode{}))
		require.NoError(t, reg.flushScheduler.Flush(t.Context()))
	}

	t.Run("active_states_block_and_handoff_to_v2_unblocks", func(t *testing.T) {
		catalog, transport := newMockCatalog(), newMockSyncer()
		reg := newTestRegistry(t, catalog, transport)
		shardA := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
		shardB := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_1_100v1"}
		mgrA, mgrB := reg.Ensure(shardA), reg.Ensure(shardB)

		// Put V1 (covers p1, p2) in Preparing on shardA -> active view blocks p2.
		require.NoError(t, mgrA.AddPreparing(t.Context(), makeBuilder(1, shardA.VChannel, 1, p1, 1001, v1)))
		require.NoError(t, reg.flushScheduler.Flush(t.Context()))
		require.True(t, reg.HasActiveViewForPartition(collID, p2, versionHasPartition(p2)))
		require.False(t, reg.HasActiveViewForPartition(collID, 99, versionHasPartition(99)))

		// Advance V1 to Up on shardA, and put V2 (covers p1 only) Up on shardB.
		driveToUp(t, reg, transport, shardA, testVersion(1, 0, 1))
		require.NoError(t, mgrB.AddPreparing(t.Context(), makeBuilder(1, shardB.VChannel, 2, p1, 2001, v2)))
		require.NoError(t, reg.flushScheduler.Flush(t.Context()))
		driveToUp(t, reg, transport, shardB, testVersion(2, 0, 1))

		// ShardB handed off to V2, but shardA still serves V1 -> p2 still blocked.
		require.True(t, reg.HasActiveViewForPartition(collID, p2, versionHasPartition(p2)))

		// Hand off shardA to V2 -> V1 transitions Up -> Down (SN not yet confirmed Down)
		// while V2 becomes Up -> p2 MUST still remain blocked until SN confirms V1 Down!
		v1VerA := testVersion(1, 0, 1)
		require.NoError(t, mgrA.AddPreparing(t.Context(), makeBuilder(1, shardA.VChannel, 2, p1, 1002, v2)))
		require.NoError(t, reg.flushScheduler.Flush(t.Context()))
		driveToUp(t, reg, transport, shardA, testVersion(2, 0, 1))
		require.Equal(t, qviews.QueryViewStateDown, mgrA.views[v1VerA].State())
		require.True(t, reg.HasActiveViewForPartition(collID, p2, versionHasPartition(p2)), "unconfirmed Down V1 must still block even when V2 is Up")

		// Once SN confirms Down for V1 on shardA, p2 unblocks immediately.
		snA := qviews.StreamingNode{PChannel: funcutil.ToPhysicalChannel(shardA.VChannel)}
		cbSN := transport.findOnSyncResponse(snA, v1VerA)
		require.NotNil(t, cbSN)
		cbSN(qviews.NewQueryViewAtStreamingNode(&viewpb.QueryViewMeta{
			CollectionId: collID, ReplicaId: shardA.ReplicaID, Vchannel: shardA.VChannel,
			Version: v1VerA.IntoProto(), State: viewpb.QueryViewState_QueryViewStateDown,
		}, &viewpb.QueryViewOfStreamingNode{}))
		require.NoError(t, reg.flushScheduler.Flush(t.Context()))
		require.False(t, reg.HasActiveViewForPartition(collID, p2, versionHasPartition(p2)))
		require.True(t, reg.HasActiveViewForPartition(collID, p1, versionHasPartition(p1)))

		// A delayed out-of-order Up report from SN must not clear sticky snConfirmedStopped.
		cbSN(qviews.NewQueryViewAtStreamingNode(&viewpb.QueryViewMeta{
			CollectionId: collID, ReplicaId: shardA.ReplicaID, Vchannel: shardA.VChannel,
			Version: v1VerA.IntoProto(), State: viewpb.QueryViewState_QueryViewStateUp,
		}, &viewpb.QueryViewOfStreamingNode{}))
		require.NoError(t, reg.flushScheduler.Flush(t.Context()))
		require.False(t, reg.HasActiveViewForPartition(collID, p2, versionHasPartition(p2)))
	})

	t.Run("coord_recovery_resets_sn_confirmed_stopped_fail_closed", func(t *testing.T) {
		downView := makeBuilder(1, "by-dev-rootcoord-dml_0_100v0", 1, p1, 1001, v1).SetQueryVersion(1).Build()
		downView.Meta.State = viewpb.QueryViewState_QueryViewStateDown
		catalog, transport := newMockCatalog(), newMockSyncer()
		catalog.listed = []*viewpb.QueryViewOfShard{downView}
		reg := newTestRegistry(t, catalog, transport)
		// Recovered Down view starts with snConfirmedStopped=false (fail-closed).
		require.True(t, reg.HasActiveViewForPartition(collID, p2, versionHasPartition(p2)))

		// Once SN re-confirms Down, it unblocks.
		shard := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
		sn := qviews.StreamingNode{PChannel: funcutil.ToPhysicalChannel(shard.VChannel)}
		cbSN := transport.findOnSyncResponse(sn, testVersion(1, 0, 1))
		require.NotNil(t, cbSN)
		cbSN(qviews.NewQueryViewAtStreamingNode(&viewpb.QueryViewMeta{
			CollectionId: collID, ReplicaId: shard.ReplicaID, Vchannel: shard.VChannel,
			Version: testVersion(1, 0, 1).IntoProto(), State: viewpb.QueryViewState_QueryViewStateDown,
		}, &viewpb.QueryViewOfStreamingNode{}))
		require.NoError(t, reg.flushScheduler.Flush(t.Context()))
		require.False(t, reg.HasActiveViewForPartition(collID, p2, versionHasPartition(p2)))
	})

	t.Run("unrecoverable_blocks_and_legacy_zero_version_matches_partition", func(t *testing.T) {
		viewUnrec := makeBuilder(1, "by-dev-rootcoord-dml_0_100v0", 1, p1, 1001, v1).SetQueryVersion(1).Build()
		viewUnrec.Meta.State = viewpb.QueryViewState_QueryViewStateUnrecoverable
		viewLegacy := makeBuilder(2, "by-dev-rootcoord-dml_0_100v1", 1, p2, 3001, 0).SetQueryVersion(1).Build()
		viewLegacy.Meta.State = viewpb.QueryViewState_QueryViewStateUp

		catalog := newMockCatalog()
		catalog.listed = []*viewpb.QueryViewOfShard{viewUnrec}
		reg := newTestRegistry(t, catalog, newMockSyncer())
		require.True(t, reg.HasActiveViewForPartition(collID, p2, versionHasPartition(p2)))

		catalogLegacy := newMockCatalog()
		catalogLegacy.listed = []*viewpb.QueryViewOfShard{viewLegacy}
		regLegacy := newTestRegistry(t, catalogLegacy, newMockSyncer())
		require.True(t, regLegacy.HasActiveViewForPartition(collID, p2, nil))
		require.False(t, regLegacy.HasActiveViewForPartition(collID, p1, nil))
	})

	t.Run("preempted_ready_to_dropping_blocks_until_sn_confirms_dropped", func(t *testing.T) {
		catalog, transport := newMockCatalog(), newMockSyncer()
		reg := newTestRegistry(t, catalog, transport)
		shard := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
		sn := qviews.StreamingNode{PChannel: funcutil.ToPhysicalChannel(shard.VChannel)}
		mgr := reg.Ensure(shard)

		// Drive V1 (schema 0, LoadInfoVersion=v1, covers p1+p2) to Ready on Coord.
		v1Ver := testVersion(1, 0, 1)
		require.NoError(t, mgr.AddPreparing(t.Context(), makeBuilder(1, shard.VChannel, 1, p1, 1001, v1)))
		require.NoError(t, reg.flushScheduler.Flush(t.Context()))
		cbQN := transport.findOnSyncResponse(testQN1, v1Ver)
		require.NotNil(t, cbQN)
		cbQN(qviews.NewQueryViewAtQueryNode(&viewpb.QueryViewMeta{
			CollectionId: collID, ReplicaId: shard.ReplicaID, Vchannel: shard.VChannel,
			Version: v1Ver.IntoProto(), State: viewpb.QueryViewState_QueryViewStateReady,
		}, &viewpb.QueryViewOfQueryNode{NodeId: testQN1.ID}))
		cbSN := transport.findOnSyncResponse(sn, v1Ver)
		require.NotNil(t, cbSN)
		cbSN(qviews.NewQueryViewAtStreamingNode(&viewpb.QueryViewMeta{
			CollectionId: collID, ReplicaId: shard.ReplicaID, Vchannel: shard.VChannel,
			Version: v1Ver.IntoProto(), State: viewpb.QueryViewState_QueryViewStateReady,
		}, &viewpb.QueryViewOfStreamingNode{}))
		require.NoError(t, reg.flushScheduler.Flush(t.Context()))
		require.Equal(t, qviews.QueryViewStateReady, mgr.views[v1Ver].State())

		// V2 (schema 0, LoadInfoVersion=v2, covers p1 only) preempts V1:
		// Coord moves V1 Ready -> Unrecoverable -> Dropping while Dropped sync
		// is still undelivered to SN.
		v2Ver := testVersion(2, 0, 1)
		require.NoError(t, mgr.AddPreparing(t.Context(), makeBuilder(1, shard.VChannel, 2, p1, 1002, v2)))
		require.NoError(t, reg.flushScheduler.Flush(t.Context()))
		require.Equal(t, qviews.QueryViewStateDropping, mgr.views[v1Ver].State())
		require.Equal(t, qviews.QueryViewStatePreparing, mgr.views[v2Ver].State())

		// MUST block p2 while SN has not confirmed Dropped, even if V2 reaches Up.
		require.True(t, reg.HasActiveViewForPartition(collID, p2, versionHasPartition(p2)))
		driveToUp(t, reg, transport, shard, v2Ver)
		require.True(t, reg.HasActiveViewForPartition(collID, p2, versionHasPartition(p2)), "V2 Up alone must not bypass SN confirmation for V1 Dropping")

		// Once SN reports Dropped for V1 (even before QN finishes dropping), p2 unblocks immediately.
		cbSNDrop := transport.findOnSyncResponse(sn, v1Ver)
		require.NotNil(t, cbSNDrop)
		cbSNDrop(qviews.NewQueryViewAtStreamingNode(&viewpb.QueryViewMeta{
			CollectionId: collID, ReplicaId: shard.ReplicaID, Vchannel: shard.VChannel,
			Version: v1Ver.IntoProto(), State: viewpb.QueryViewState_QueryViewStateDropped,
		}, &viewpb.QueryViewOfStreamingNode{}))
		require.NoError(t, reg.flushScheduler.Flush(t.Context()))
		require.Equal(t, qviews.QueryViewStateDropping, mgr.views[v1Ver].State(), "QN has not dropped yet")
		require.False(t, reg.HasActiveViewForPartition(collID, p2, versionHasPartition(p2)))
		require.True(t, reg.HasActiveViewForPartition(collID, p1, versionHasPartition(p1)))
	})

	t.Run("multi_schema_down_view_blocks_until_sn_confirms_down", func(t *testing.T) {
		catalog, transport := newMockCatalog(), newMockSyncer()
		reg := newTestRegistry(t, catalog, transport)
		shard := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
		sn := qviews.StreamingNode{PChannel: funcutil.ToPhysicalChannel(shard.VChannel)}
		mgr := reg.Ensure(shard)

		// V1 at schema 0 (covers p1+p2) reaches Up.
		v1Ver := testVersion(1, 0, 1)
		require.NoError(t, mgr.AddPreparing(t.Context(), makeBuilder(1, shard.VChannel, 1, p1, 1001, v1).SetSchemaVersion(0)))
		require.NoError(t, reg.flushScheduler.Flush(t.Context()))
		driveToUp(t, reg, transport, shard, v1Ver)

		// V2 at schema 1 (covers p1 only) reaches Up, and PublishSchema(1) moves
		// schema-0 V1 from Up -> Down (while SN still reports Up).
		v2Ver := testVersion(2, 0, 1)
		require.NoError(t, mgr.AddPreparing(t.Context(), makeBuilder(1, shard.VChannel, 2, p1, 1002, v2).SetSchemaVersion(1)))
		require.NoError(t, reg.flushScheduler.Flush(t.Context()))
		driveToUp(t, reg, transport, shard, v2Ver)
		mgr.PublishSchema(1)
		require.NoError(t, reg.flushScheduler.Flush(t.Context()))
		require.Equal(t, qviews.QueryViewStateDown, mgr.views[v1Ver].State())

		// Schema-1 V2 Up does NOT fence schema-0 queries on SN -> p2 MUST stay blocked.
		require.True(t, reg.HasActiveViewForPartition(collID, p2, versionHasPartition(p2)))

		// Once SN confirms Down for schema-0 V1, p2 unblocks immediately.
		cbSN := transport.findOnSyncResponse(sn, v1Ver)
		require.NotNil(t, cbSN)
		cbSN(qviews.NewQueryViewAtStreamingNode(&viewpb.QueryViewMeta{
			CollectionId: collID, ReplicaId: shard.ReplicaID, Vchannel: shard.VChannel,
			Version: v1Ver.IntoProto(), State: viewpb.QueryViewState_QueryViewStateDown,
		}, &viewpb.QueryViewOfStreamingNode{}))
		require.NoError(t, reg.flushScheduler.Flush(t.Context()))
		require.False(t, reg.HasActiveViewForPartition(collID, p2, versionHasPartition(p2)))
	})

	t.Run("retiring_replica_down_view_blocks_until_sn_confirms_down", func(t *testing.T) {
		catalog, transport := newMockCatalog(), newMockSyncer()
		reg := newTestRegistry(t, catalog, transport)
		shard := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
		sn := qviews.StreamingNode{PChannel: funcutil.ToPhysicalChannel(shard.VChannel)}
		mgr := reg.Ensure(shard)

		v1Ver := testVersion(1, 0, 1)
		require.NoError(t, mgr.AddPreparing(t.Context(), makeBuilder(1, shard.VChannel, 1, p1, 1001, v1)))
		require.NoError(t, reg.flushScheduler.Flush(t.Context()))
		driveToUp(t, reg, transport, shard, v1Ver)

		// RequestRelease moves V1 Up -> Down without any replacement Up view on this shard.
		require.NoError(t, mgr.RequestRelease(t.Context()))
		require.NoError(t, reg.flushScheduler.Flush(t.Context()))
		require.Equal(t, qviews.QueryViewStateDown, mgr.views[v1Ver].State())
		require.True(t, reg.HasActiveViewForPartition(collID, p2, versionHasPartition(p2)))

		// After SN confirms Down, p2 unblocks even while QN teardown continues.
		cbSN := transport.findOnSyncResponse(sn, v1Ver)
		require.NotNil(t, cbSN)
		cbSN(qviews.NewQueryViewAtStreamingNode(&viewpb.QueryViewMeta{
			CollectionId: collID, ReplicaId: shard.ReplicaID, Vchannel: shard.VChannel,
			Version: v1Ver.IntoProto(), State: viewpb.QueryViewState_QueryViewStateDown,
		}, &viewpb.QueryViewOfStreamingNode{}))
		require.NoError(t, reg.flushScheduler.Flush(t.Context()))
		require.False(t, reg.HasActiveViewForPartition(collID, p2, versionHasPartition(p2)))
	})

	t.Run("before_version_filter_and_preempt_down_views", func(t *testing.T) {
		const v3 = uint64(103)
		versionContainsP2 := func(version uint64) bool {
			return version == v1 || version == v3
		}
		catalog, transport := newMockCatalog(), newMockSyncer()
		reg := newTestRegistry(t, catalog, transport)
		shard := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
		sn := qviews.StreamingNode{PChannel: funcutil.ToPhysicalChannel(shard.VChannel)}
		mgr := reg.Ensure(shard)

		// V1 (covers p1+p2) reaches Up; V2 (covers p1 only) replaces V1 -> V1 enters ordinary Down (PreemptServingLease=false).
		v1Ver := testVersion(1, 0, 1)
		v2Ver := testVersion(2, 0, 1)
		require.NoError(t, mgr.AddPreparing(t.Context(), makeBuilder(1, shard.VChannel, 1, p1, 1001, v1)))
		require.NoError(t, reg.flushScheduler.Flush(t.Context()))
		driveToUp(t, reg, transport, shard, v1Ver)

		require.NoError(t, mgr.AddPreparing(t.Context(), makeBuilder(1, shard.VChannel, 2, p1, 1002, v2)))
		require.NoError(t, reg.flushScheduler.Flush(t.Context()))
		driveToUp(t, reg, transport, shard, v2Ver)
		require.Equal(t, qviews.QueryViewStateDown, mgr.views[v1Ver].State())
		require.False(t, mgr.views[v1Ver].View().GetMeta().GetControl().GetPreemptServingLease())

		// Concurrent LoadPartitions adds V3 (LoadInfoVersion=103 >= v2, covers p2).
		v3Ver := testVersion(3, 0, 1)
		require.NoError(t, mgr.AddPreparing(t.Context(), makeBuilder(1, shard.VChannel, 3, p2, 1003, v3)))
		require.NoError(t, reg.flushScheduler.Flush(t.Context()))

		// HasActiveViewForPartitionsBeforeVersion(v2) sees V1 (< v2), ignores V3 (>= v2).
		require.True(t, reg.HasActiveViewForPartitionsBeforeVersion(collID, v2, []int64{p2}, versionContainsP2))
		require.False(t, reg.HasActiveViewForPartitionsBeforeVersion(collID, v2, nil, versionContainsP2))

		// PreemptDownViewsForPartitionsBeforeVersion strengthens ONLY V1 (Down, < v2) with PreemptServingLease=true.
		reg.PreemptDownViewsForPartitionsBeforeVersion(t.Context(), collID, v2, []int64{p2}, versionContainsP2)
		require.NoError(t, reg.flushScheduler.Flush(t.Context()))
		require.True(t, mgr.views[v1Ver].View().GetMeta().GetControl().GetPreemptServingLease())
		require.False(t, mgr.views[v2Ver].View().GetMeta().GetControl().GetPreemptServingLease(), "Up V2 must not be preempted")
		require.False(t, mgr.views[v3Ver].View().GetMeta().GetControl().GetPreemptServingLease(), "Preparing V3 >= v2 must not be preempted")

		// Idempotent: second call does not trigger extra sync calls.
		syncCallsBefore := transport.numSyncCalls()
		reg.PreemptDownViewsForPartitionsBeforeVersion(t.Context(), collID, v2, []int64{p2}, versionContainsP2)
		require.NoError(t, reg.flushScheduler.Flush(t.Context()))
		require.Equal(t, syncCallsBefore, transport.numSyncCalls())

		// Once SN confirms V1 Down, HasActiveViewForPartitionsBeforeVersion(v2) becomes false
		// even though V3 (LoadInfoVersion=103 >= v2) is still Preparing with p2!
		cbSN := transport.findOnSyncResponse(sn, v1Ver)
		require.NotNil(t, cbSN)
		cbSN(qviews.NewQueryViewAtStreamingNode(&viewpb.QueryViewMeta{
			CollectionId: collID, ReplicaId: shard.ReplicaID, Vchannel: shard.VChannel,
			Version: v1Ver.IntoProto(), State: viewpb.QueryViewState_QueryViewStateDown,
		}, &viewpb.QueryViewOfStreamingNode{}))
		require.NoError(t, reg.flushScheduler.Flush(t.Context()))
		require.False(t, reg.HasActiveViewForPartitionsBeforeVersion(collID, v2, []int64{p2}, versionContainsP2))
		require.True(t, reg.HasActiveViewForPartition(collID, p2, versionContainsP2), "DropPartition check still sees V3")
	})

	t.Run("legacy_version_zero_preempt_down_views", func(t *testing.T) {
		catalog, transport := newMockCatalog(), newMockSyncer()
		shard := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
		v1Legacy := makeBuilder(1, shard.VChannel, 1, p2, 1001, 0).Build()
		v1Legacy.Meta.State = viewpb.QueryViewState_QueryViewStateDown
		v2Legacy := makeBuilder(1, shard.VChannel, 2, p1, 1002, 0).Build()
		v2Legacy.Meta.State = viewpb.QueryViewState_QueryViewStateDown
		catalog.listed = []*viewpb.QueryViewOfShard{v1Legacy, v2Legacy}

		reg, err := RecoverShardViewRegistry(t.Context(), catalog, transport)
		require.NoError(t, err)
		t.Cleanup(reg.Close)

		mgr := reg.Get(shard)
		require.NotNil(t, mgr)
		reg.PreemptDownViewsForPartitionsBeforeVersion(t.Context(), collID, v2, []int64{p2}, nil)
		require.NoError(t, reg.flushScheduler.Flush(t.Context()))
		require.True(t, mgr.views[testVersion(1, 0, 1)].View().GetMeta().GetControl().GetPreemptServingLease(),
			"legacy Down view covering p2 must be strengthened")
		require.False(t, mgr.views[testVersion(2, 0, 1)].View().GetMeta().GetControl().GetPreemptServingLease(),
			"legacy Down view not covering p2 must stay untouched")
	})
}
