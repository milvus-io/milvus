package balancer

import (
	"testing"

	"github.com/cespare/xxhash/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	balancercache "github.com/milvus-io/milvus/internal/views/coord/balancer/cache"
	"github.com/milvus-io/milvus/internal/views/coord/coordview"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

func policyTestConfig() *BalanceConfig {
	return DefaultBalanceConfig()
}

func distinctAssignmentNodes(assignments map[int64]int64) map[int64]struct{} {
	nodes := make(map[int64]struct{})
	for _, nodeID := range assignments {
		nodes[nodeID] = struct{}{}
	}
	return nodes
}

func shardDataView(vchannel string, partitionID int64, segmentIDs ...int64) *viewpb.DataViewOfShard {
	return &viewpb.DataViewOfShard{
		Vchannel: vchannel,
		Partitions: []*viewpb.DataViewOfPartition{
			{PartitionId: partitionID, SegmentIds: segmentIDs},
		},
	}
}

func splitShardDataView(vchannel string, splitSource *viewpb.SplitSource, partitionID int64, segmentIDs ...int64) *viewpb.DataViewOfShard {
	s := shardDataView(vchannel, partitionID, segmentIDs...)
	s.SplitSource = splitSource
	return s
}

func assignmentsFromBuilder(builder *qviews.QueryViewAtCoordBuilder) map[int64]int64 {
	return flattenAssignments(builder.Build())
}

func upStats(version qviews.DataVersion, placements ...testSegmentPlacement) *coordview.ShardStats {
	return testShardStats(
		&qviews.QueryViewVersion{DataVersion: version, QueryVersion: 1},
		1,
		placements...,
	)
}

func TestDefaultBalancePolicy_SkipsWithdrawnCollection(t *testing.T) {
	shardID := qviews.ShardID{ReplicaID: 10, VChannel: "by-dev-rootcoord-dml_0_1v0"}
	c := balancercache.New(policyTestConfig())
	c.PublishShard(shardID, testShardStats(nil, 0, placement(101, 1, 1, coordview.SegmentStateUp)))

	plan := NewDefaultBalancePolicy().Plan(c, []qviews.ShardID{shardID, shardID})

	require.Empty(t, plan.Prepares)
	require.Empty(t, plan.Releases)
}

// The two-node ordering tests use shards that all prefer node 2 on an empty
// cluster. The second choice therefore depends on the first placement.
func requirePrefersNodeTwo(t *testing.T, collection int64, id qviews.ShardID) {
	t.Helper()
	hash := xxhash.Sum64String(id.VChannel)
	require.Less(t, allocTie(collection, id.ReplicaID, hash, 2), allocTie(collection, id.ReplicaID, hash, 1))
}

func TestDefaultBalancePolicy_MandatoryInitialLoadAllocatesLargestRowCountFirst(t *testing.T) {
	const collectionID, replicaID int64 = 1, 10
	shardID := qviews.ShardID{ReplicaID: replicaID, VChannel: "by-dev-rootcoord-dml_0_1v0"}
	cfg := cfgFor(collectionID, replicaID, []int64{1}, nil)
	c := newTestCache(cfg)
	publishTestData(c, collectionID, qviews.DataVersion{StreamingVersion: 1}, map[int64]*SegmentDataView{
		101: {SegmentID: 101, PartitionID: 1, LogicalSize: 100_000},
		102: {SegmentID: 102, PartitionID: 1, LogicalSize: 800_000},
	}, shardDataView("by-dev-rootcoord-dml_0_1v0", 1, 101, 102))
	publishTestNodes(c,
		&NodeInfo{NodeID: 1, Alive: true, ResourceGroup: "rg1"},
		&NodeInfo{NodeID: 2, Alive: true, ResourceGroup: "rg1"},
	)

	plan := NewDefaultBalancePolicy().Plan(c, []qviews.ShardID{shardID})

	require.Contains(t, plan.Prepares, shardID)
	assignments := assignmentsFromBuilder(plan.Prepares[shardID])
	requirePrefersNodeTwo(t, collectionID, shardID)
	assert.Equal(t, int64(2), assignments[102], "the largest segment breaks the initial tie")
	assert.Equal(t, int64(1), assignments[101], "segment with fewer rows fills the less loaded node")
}

func TestDefaultBalancePolicy_SmallShardStaysWithinOneNodeFanout(t *testing.T) {
	const collectionID, replicaID int64 = 1, 10
	shardID := qviews.ShardID{ReplicaID: replicaID, VChannel: "by-dev-rootcoord-dml_0_1v0"}
	cfg := cfgFor(collectionID, replicaID, []int64{1}, nil)
	c := newTestCache(cfg)
	publishTestData(c, collectionID, qviews.DataVersion{StreamingVersion: 1}, map[int64]*SegmentDataView{
		101: {SegmentID: 101, PartitionID: 1, LogicalSize: 40_000},
		102: {SegmentID: 102, PartitionID: 1, LogicalSize: 30_000},
		103: {SegmentID: 103, PartitionID: 1, LogicalSize: 20_000},
		104: {SegmentID: 104, PartitionID: 1, LogicalSize: 10_000},
	}, shardDataView("by-dev-rootcoord-dml_0_1v0", 1, 101, 102, 103, 104))
	publishTestNodes(c,
		&NodeInfo{NodeID: 1, Alive: true, ResourceGroup: "rg1"},
		&NodeInfo{NodeID: 2, Alive: true, ResourceGroup: "rg1"},
		&NodeInfo{NodeID: 3, Alive: true, ResourceGroup: "rg1"},
	)

	plan := NewDefaultBalancePolicy().Plan(c, []qviews.ShardID{shardID})

	require.Contains(t, plan.Prepares, shardID)
	assignments := assignmentsFromBuilder(plan.Prepares[shardID])
	assert.Len(t, distinctAssignmentNodes(assignments), 1)
}

func TestDefaultBalancePolicy_TenSmallSegmentsConsolidate(t *testing.T) {
	const collectionID, replicaID int64 = 1, 10
	shardID := qviews.ShardID{ReplicaID: replicaID, VChannel: "by-dev-rootcoord-dml_0_1v0"}
	cfg := cfgFor(collectionID, replicaID, []int64{1}, nil)
	c := newTestCache(cfg)
	segments := make(map[int64]*SegmentDataView, 10)
	segmentIDs := make([]int64, 0, 10)
	for i := int64(0); i < 10; i++ {
		segmentID := int64(101) + i
		segments[segmentID] = &SegmentDataView{SegmentID: segmentID, PartitionID: 1, LogicalSize: 10_000}
		segmentIDs = append(segmentIDs, segmentID)
	}
	publishTestData(c, collectionID, qviews.DataVersion{StreamingVersion: 1}, segments, shardDataView("by-dev-rootcoord-dml_0_1v0", 1, segmentIDs...))
	publishTestNodes(c,
		&NodeInfo{NodeID: 1, Alive: true, ResourceGroup: "rg1"},
		&NodeInfo{NodeID: 2, Alive: true, ResourceGroup: "rg1"},
		&NodeInfo{NodeID: 3, Alive: true, ResourceGroup: "rg1"},
	)

	plan := NewDefaultBalancePolicy().Plan(c, []qviews.ShardID{shardID})

	require.Contains(t, plan.Prepares, shardID)
	assignments := assignmentsFromBuilder(plan.Prepares[shardID])
	assert.Len(t, distinctAssignmentNodes(assignments), 1)
}

func TestDefaultBalancePolicy_EqualRowsUseSegmentIDOrder(t *testing.T) {
	const collectionID, replicaID int64 = 1, 10
	shardID := qviews.ShardID{ReplicaID: replicaID, VChannel: "by-dev-rootcoord-dml_0_1v0"}
	cfg := cfgFor(collectionID, replicaID, []int64{1}, nil)
	c := newTestCache(cfg)
	publishTestData(c, collectionID, qviews.DataVersion{StreamingVersion: 1}, map[int64]*SegmentDataView{
		101: {SegmentID: 101, PartitionID: 1, LogicalSize: 100_000},
		102: {SegmentID: 102, PartitionID: 1, LogicalSize: 100_000},
	}, shardDataView("by-dev-rootcoord-dml_0_1v0", 1, 102, 101))
	publishTestNodes(c,
		&NodeInfo{NodeID: 1, Alive: true, ResourceGroup: "rg1"},
		&NodeInfo{NodeID: 2, Alive: true, ResourceGroup: "rg1"},
	)

	plan := NewDefaultBalancePolicy().Plan(c, []qviews.ShardID{shardID})

	require.Contains(t, plan.Prepares, shardID)
	assignments := assignmentsFromBuilder(plan.Prepares[shardID])
	requirePrefersNodeTwo(t, collectionID, shardID)
	assert.Equal(t, int64(2), assignments[101])
	assert.Equal(t, int64(1), assignments[102])
}

func TestDefaultBalancePolicy_PredictedLoadCoordinatesAcrossShards(t *testing.T) {
	const collectionID, replicaID int64 = 1, 10
	shardA := qviews.ShardID{ReplicaID: replicaID, VChannel: "by-dev-rootcoord-dml_0_1v0"}
	shardB := qviews.ShardID{ReplicaID: replicaID, VChannel: "by-dev-rootcoord-dml_0_1v1"}
	cfg := cfgFor(collectionID, replicaID, []int64{1}, nil)
	c := newTestCache(cfg)
	profile := DefaultBalanceConfig()
	profile.ResourceGroupAbsoluteTolerance = 1
	c.UpdateBalanceConfig(profile)
	publishTestData(c, collectionID, qviews.DataVersion{StreamingVersion: 1}, map[int64]*SegmentDataView{
		101: {SegmentID: 101, PartitionID: 1, LogicalSize: 600},
		201: {SegmentID: 201, PartitionID: 1, LogicalSize: 600},
	}, shardDataView("by-dev-rootcoord-dml_0_1v0", 1, 101), shardDataView("by-dev-rootcoord-dml_0_1v1", 1, 201))
	publishTestNodes(c,
		&NodeInfo{NodeID: 1, Alive: true, ResourceGroup: "rg1"},
		&NodeInfo{NodeID: 2, Alive: true, ResourceGroup: "rg1"},
	)

	plan := NewDefaultBalancePolicy().Plan(c, []qviews.ShardID{shardB, shardA})

	require.Contains(t, plan.Prepares, shardA)
	require.Contains(t, plan.Prepares, shardB)
	requirePrefersNodeTwo(t, collectionID, shardA)
	requirePrefersNodeTwo(t, collectionID, shardB)
	assert.Equal(t, int64(2), assignmentsFromBuilder(plan.Prepares[shardA])[101])
	assert.Equal(t, int64(1), assignmentsFromBuilder(plan.Prepares[shardB])[201])
}

func TestDefaultBalancePolicy_ReusedShardRowsAreNotDoubleCounted(t *testing.T) {
	const collectionID, replicaID int64 = 1, 10
	desiredVersion := qviews.DataVersion{StreamingVersion: 2}
	shardA := qviews.ShardID{ReplicaID: replicaID, VChannel: "by-dev-rootcoord-dml_0_1v0"}
	shardB := qviews.ShardID{ReplicaID: replicaID, VChannel: "by-dev-rootcoord-dml_0_1v1"}
	cfg := cfgFor(collectionID, replicaID, []int64{1}, nil)
	c := newTestCache(cfg)
	config := policyTestConfig()
	config.ResourceGroupAbsoluteTolerance = 1
	config.CollectionConcentrationWeight = 0
	config.MoveCostPerUnit = 10
	c.UpdateBalanceConfig(config)
	publishTestData(c, collectionID, desiredVersion, map[int64]*SegmentDataView{
		101: {SegmentID: 101, PartitionID: 1, LogicalSize: 100_000},
		201: {SegmentID: 201, PartitionID: 1, LogicalSize: 50_000},
	}, shardDataView("by-dev-rootcoord-dml_0_1v0", 1, 101), shardDataView("by-dev-rootcoord-dml_0_1v1", 1, 201))
	c.PublishShard(shardA, upStats(
		qviews.DataVersion{StreamingVersion: 1},
		placement(101, 1, 1, coordview.SegmentStateUp),
	))
	publishTestNodes(c,
		&NodeInfo{NodeID: 1, Alive: true, ResourceGroup: "rg1"},
		&NodeInfo{NodeID: 2, Alive: true, ResourceGroup: "rg1"},
	)

	publishBackgroundRows(c, map[int64]int64{2: 150_000})

	plan := NewDefaultBalancePolicy().Plan(c, []qviews.ShardID{shardB, shardA})

	require.Contains(t, plan.Prepares, shardA)
	require.Contains(t, plan.Prepares, shardB)
	assert.Equal(t, int64(1), assignmentsFromBuilder(plan.Prepares[shardA])[101])
	assert.Equal(t, int64(1), assignmentsFromBuilder(plan.Prepares[shardB])[201],
		"shard A must contribute 100k rows once, not 200k rows after reuse")
}

func TestDefaultBalancePolicy_RetainedOldReplicaDoesNotReserveTargetRows(t *testing.T) {
	const collectionID, replicaID int64 = 1, 10
	releaseShard := qviews.ShardID{ReplicaID: 99, VChannel: "by-dev-rootcoord-dml_0_1v9"}
	loadShard := qviews.ShardID{ReplicaID: replicaID, VChannel: "by-dev-rootcoord-dml_0_1v0"}
	cfg := cfgFor(collectionID, replicaID, []int64{1}, nil)
	c := newTestCache(cfg)
	publishTestData(c, collectionID, qviews.DataVersion{StreamingVersion: 1}, map[int64]*SegmentDataView{
		201: {SegmentID: 201, PartitionID: 1, LogicalSize: 50_000},
	}, shardDataView("by-dev-rootcoord-dml_0_1v0", 1, 201))
	c.PublishShard(releaseShard, withSegmentRows(upStats(
		qviews.DataVersion{StreamingVersion: 1},
		placement(101, 1, 1, coordview.SegmentStateUp),
	), map[int64]int64{101: 100_000}))
	publishTestNodes(c,
		&NodeInfo{NodeID: 1, Alive: true, ResourceGroup: "rg1"},
		&NodeInfo{NodeID: 2, Alive: true, ResourceGroup: "rg1"},
	)

	publishBackgroundRows(c, map[int64]int64{1: 100_000, 2: 150_000})

	plan := NewDefaultBalancePolicy().Plan(c, []qviews.ShardID{loadShard, releaseShard})

	assert.Empty(t, plan.Releases)
	require.Contains(t, plan.Prepares, loadShard)
	assert.Equal(t, int64(1), assignmentsFromBuilder(plan.Prepares[loadShard])[201],
		"the old replica keeps its Up but no longer reserves target rows")
}

func TestDefaultBalancePolicy_OptionalOptimizationRequiresMovement(t *testing.T) {
	const collectionID, replicaID int64 = 1, 10
	version := qviews.DataVersion{StreamingVersion: 1}
	shardID := qviews.ShardID{ReplicaID: replicaID, VChannel: "by-dev-rootcoord-dml_0_1v0"}
	cfg := cfgFor(collectionID, replicaID, []int64{1}, nil)
	c := newTestCache(cfg)
	publishTestData(c, collectionID, version, map[int64]*SegmentDataView{
		101: {SegmentID: 101, PartitionID: 1, LogicalSize: 100},
	}, shardDataView("by-dev-rootcoord-dml_0_1v0", 1, 101))
	c.PublishShard(shardID, upStats(version, placement(101, 1, 1, coordview.SegmentStateUp)))
	publishTestNodes(c,
		&NodeInfo{NodeID: 1, Alive: true, ResourceGroup: "rg1"},
		&NodeInfo{NodeID: 2, Alive: true, ResourceGroup: "rg1"},
	)

	publishBackgroundRows(c, map[int64]int64{2: 100})

	plan := NewDefaultBalancePolicy().Plan(c, []qviews.ShardID{shardID})

	assert.NotContains(t, plan.Prepares, shardID)
}

func TestDefaultBalancePolicy_OptionalOptimizationAcceptedWhenWorthCost(t *testing.T) {
	const collectionID, replicaID int64 = 1, 10
	version := qviews.DataVersion{StreamingVersion: 1}
	shardID := qviews.ShardID{ReplicaID: replicaID, VChannel: "by-dev-rootcoord-dml_0_1v0"}
	cfg := cfgFor(collectionID, replicaID, []int64{1}, nil)
	c := newTestCache(cfg)
	profile := DefaultBalanceConfig()
	profile.ResourceGroupAbsoluteTolerance = 1
	c.UpdateBalanceConfig(profile)
	publishTestData(c, collectionID, version, map[int64]*SegmentDataView{
		101: {SegmentID: 101, PartitionID: 1, LogicalSize: 10},
	}, shardDataView("by-dev-rootcoord-dml_0_1v0", 1, 101))
	c.PublishShard(shardID, upStats(version, placement(101, 1, 1, coordview.SegmentStateUp)))
	publishTestNodes(c,
		&NodeInfo{NodeID: 1, Alive: true, ResourceGroup: "rg1"},
		&NodeInfo{NodeID: 2, Alive: true, ResourceGroup: "rg1"},
	)

	publishBackgroundRows(c, map[int64]int64{1: 890})

	refreshing := newPlanningContext(c)
	refreshing.deferOptimization = true
	policy := NewDefaultBalancePolicy()
	require.Empty(t, policy.Plan(refreshing, []qviews.ShardID{shardID}).Prepares, "partial target totals must not trigger an optional migration")

	plan := policy.Plan(c, []qviews.ShardID{shardID})

	require.Contains(t, plan.Prepares, shardID)
	assert.Equal(t, int64(2), assignmentsFromBuilder(plan.Prepares[shardID])[101])
}

func TestDefaultBalancePolicy_OptionalWithinToleranceStaysPut(t *testing.T) {
	const collectionID, replicaID int64 = 1, 10
	version := qviews.DataVersion{StreamingVersion: 1}
	shardID := qviews.ShardID{ReplicaID: replicaID, VChannel: "by-dev-rootcoord-dml_0_1v0"}
	cfg := cfgFor(collectionID, replicaID, []int64{1}, nil)
	c := newTestCache(cfg)
	publishTestData(c, collectionID, version, map[int64]*SegmentDataView{
		101: {SegmentID: 101, PartitionID: 1, LogicalSize: 10},
	}, shardDataView("by-dev-rootcoord-dml_0_1v0", 1, 101))
	c.PublishShard(shardID, upStats(version, placement(101, 1, 1, coordview.SegmentStateUp)))
	publishTestNodes(c,
		&NodeInfo{NodeID: 1, Alive: true, ResourceGroup: "rg1"},
		&NodeInfo{NodeID: 2, Alive: true, ResourceGroup: "rg1"},
	)

	publishBackgroundRows(c, map[int64]int64{1: 890})

	plan := NewDefaultBalancePolicy().Plan(c, []qviews.ShardID{shardID})

	require.Empty(t, plan.Prepares, "assignment changes within tolerance do not justify movement")
}

func TestDefaultBalancePolicy_LowBenefitScaleOutDoesNotOpenBeyondFanoutBudget(t *testing.T) {
	const collectionID, replicaID int64 = 1, 10
	version := qviews.DataVersion{StreamingVersion: 1}
	shardID := qviews.ShardID{ReplicaID: replicaID, VChannel: "by-dev-rootcoord-dml_0_1v0"}
	cfg := cfgFor(collectionID, replicaID, []int64{1}, nil)
	c := newTestCache(cfg)
	publishTestData(c, collectionID, version, map[int64]*SegmentDataView{
		101: {SegmentID: 101, PartitionID: 1, LogicalSize: 80_000},
		102: {SegmentID: 102, PartitionID: 1, LogicalSize: 40_000},
		103: {SegmentID: 103, PartitionID: 1, LogicalSize: 20_000},
		104: {SegmentID: 104, PartitionID: 1, LogicalSize: 10_000},
	}, shardDataView("by-dev-rootcoord-dml_0_1v0", 1, 101, 102, 103, 104))
	c.PublishShard(shardID, upStats(
		version,
		placement(101, 1, 1, coordview.SegmentStateUp),
		placement(102, 1, 2, coordview.SegmentStateUp),
		placement(103, 1, 2, coordview.SegmentStateUp),
		placement(104, 1, 2, coordview.SegmentStateUp),
	))
	publishTestNodes(c,
		&NodeInfo{NodeID: 1, Alive: true, ResourceGroup: "rg1"},
		&NodeInfo{NodeID: 2, Alive: true, ResourceGroup: "rg1"},
		&NodeInfo{NodeID: 3, Alive: true, ResourceGroup: "rg1"},
	)

	plan := NewDefaultBalancePolicy().Plan(c, []qviews.ShardID{shardID})

	assert.NotContains(t, plan.Prepares, shardID)
}

func TestDefaultBalancePolicy_HighBenefitScaleOutUsesNewNodeWithinFanoutBudget(t *testing.T) {
	const collectionID, replicaID int64 = 1, 10
	version := qviews.DataVersion{StreamingVersion: 1}
	shardID := qviews.ShardID{ReplicaID: replicaID, VChannel: "by-dev-rootcoord-dml_0_1v0"}
	cfg := cfgFor(collectionID, replicaID, []int64{1}, nil)
	c := newTestCache(cfg)
	segments := make(map[int64]*SegmentDataView, 10)
	segmentIDs := make([]int64, 0, 10)
	placements := make([]testSegmentPlacement, 0, 10)
	for i := int64(0); i < 10; i++ {
		segmentID := int64(101) + i
		segments[segmentID] = &SegmentDataView{SegmentID: segmentID, PartitionID: 1, LogicalSize: 100_000}
		segmentIDs = append(segmentIDs, segmentID)
		nodeID := int64(1)
		if i >= 5 {
			nodeID = 2
		}
		placements = append(placements, placement(segmentID, 1, nodeID, coordview.SegmentStateUp))
	}
	publishTestData(c, collectionID, version, segments, shardDataView("by-dev-rootcoord-dml_0_1v0", 1, segmentIDs...))
	c.PublishShard(shardID, upStats(version, placements...))
	publishTestNodes(c,
		&NodeInfo{NodeID: 1, Alive: true, ResourceGroup: "rg1"},
		&NodeInfo{NodeID: 2, Alive: true, ResourceGroup: "rg1"},
		&NodeInfo{NodeID: 3, Alive: true, ResourceGroup: "rg1"},
	)

	plan := NewDefaultBalancePolicy().Plan(c, []qviews.ShardID{shardID})

	require.Contains(t, plan.Prepares, shardID)
	assignments := assignmentsFromBuilder(plan.Prepares[shardID])
	assert.Contains(t, distinctAssignmentNodes(assignments), int64(3))
}

func TestDefaultBalancePolicy_LargeSegmentMovesWhenGainPaysItsCost(t *testing.T) {
	const collectionID, replicaID int64 = 1, 10
	version := qviews.DataVersion{StreamingVersion: 1}
	shardID := qviews.ShardID{ReplicaID: replicaID, VChannel: "by-dev-rootcoord-dml_0_1v0"}
	cfg := cfgFor(collectionID, replicaID, []int64{1}, nil)
	c := newTestCache(cfg)
	c.UpdateBalanceConfig(DefaultBalanceConfig())
	publishTestData(c, collectionID, version, map[int64]*SegmentDataView{
		101: {SegmentID: 101, PartitionID: 1, LogicalSize: 1_000_000},
	}, shardDataView("by-dev-rootcoord-dml_0_1v0", 1, 101))
	c.PublishShard(shardID, upStats(
		version,
		placement(101, 1, 1, coordview.SegmentStateUp),
	))
	publishTestNodes(c,
		&NodeInfo{NodeID: 1, Alive: true, ResourceGroup: "rg1"},
		&NodeInfo{NodeID: 2, Alive: true, ResourceGroup: "rg1"},
	)

	publishBackgroundRows(c, map[int64]int64{1: 100_000_000})

	plan := NewDefaultBalancePolicy().Plan(c, []qviews.ShardID{shardID})

	require.Contains(t, plan.Prepares, shardID)
	assert.Equal(t, int64(2), assignmentsFromBuilder(plan.Prepares[shardID])[101])
}

func TestDefaultBalancePolicy_DefaultFanoutBudgetRejectsPureLoadOnlyOverflow(t *testing.T) {
	const collectionID, replicaID int64 = 1, 10
	version := qviews.DataVersion{StreamingVersion: 1}
	shardID := qviews.ShardID{ReplicaID: replicaID, VChannel: "by-dev-rootcoord-dml_0_1v0"}
	cfg := cfgFor(collectionID, replicaID, []int64{1}, nil)
	c := newTestCache(cfg)
	c.UpdateBalanceConfig(DefaultBalanceConfig())
	publishTestData(c, collectionID, version, map[int64]*SegmentDataView{
		101: {SegmentID: 101, PartitionID: 1, LogicalSize: 99_000},
		102: {SegmentID: 102, PartitionID: 1, LogicalSize: 1_000},
	}, shardDataView("by-dev-rootcoord-dml_0_1v0", 1, 101, 102))
	c.PublishShard(shardID, upStats(
		version,
		placement(101, 1, 1, coordview.SegmentStateUp),
		placement(102, 1, 1, coordview.SegmentStateUp),
	))
	publishTestNodes(c,
		&NodeInfo{NodeID: 1, Alive: true, ResourceGroup: "rg1"},
		&NodeInfo{NodeID: 2, Alive: true, ResourceGroup: "rg1"},
		&NodeInfo{NodeID: 3, Alive: true, ResourceGroup: "rg1"},
	)

	plan := NewDefaultBalancePolicy().Plan(c, []qviews.ShardID{shardID})

	assert.NotContains(t, plan.Prepares, shardID,
		"a shard fitting one target must not open another node only for a tiny load-score gain")
}

func TestDefaultBalancePolicy_SmallSpreadShardConsolidates(t *testing.T) {
	const collectionID, replicaID int64 = 1, 10
	version := qviews.DataVersion{StreamingVersion: 1}
	shardID := qviews.ShardID{ReplicaID: replicaID, VChannel: "by-dev-rootcoord-dml_0_1v0"}
	cfg := cfgFor(collectionID, replicaID, []int64{1}, nil)
	c := newTestCache(cfg)
	segments := make(map[int64]*SegmentDataView, 10)
	segmentIDs := make([]int64, 0, 10)
	placements := make([]testSegmentPlacement, 0, 10)
	for i := int64(0); i < 10; i++ {
		segmentID := int64(101) + i
		nodeID := 1 + i%3
		segments[segmentID] = &SegmentDataView{SegmentID: segmentID, PartitionID: 1, LogicalSize: 10_000}
		segmentIDs = append(segmentIDs, segmentID)
		placements = append(placements, placement(segmentID, 1, nodeID, coordview.SegmentStateUp))
	}
	publishTestData(c, collectionID, version, segments, shardDataView("by-dev-rootcoord-dml_0_1v0", 1, segmentIDs...))
	c.PublishShard(shardID, upStats(version, placements...))
	publishTestNodes(c,
		&NodeInfo{NodeID: 1, Alive: true, ResourceGroup: "rg1"},
		&NodeInfo{NodeID: 2, Alive: true, ResourceGroup: "rg1"},
		&NodeInfo{NodeID: 3, Alive: true, ResourceGroup: "rg1"},
	)

	plan := NewDefaultBalancePolicy().Plan(c, []qviews.ShardID{shardID})

	require.Contains(t, plan.Prepares, shardID)
	assert.Len(t, distinctAssignmentNodes(assignmentsFromBuilder(plan.Prepares[shardID])), 1)
}

func TestDefaultBalancePolicy_AppliedOptionalCandidateIsStable(t *testing.T) {
	const collectionID, replicaID int64 = 1, 10
	version := qviews.DataVersion{StreamingVersion: 1}
	shardID := qviews.ShardID{ReplicaID: replicaID, VChannel: "by-dev-rootcoord-dml_0_1v0"}
	cfg := cfgFor(collectionID, replicaID, []int64{1}, nil)
	c := newTestCache(cfg)
	c.UpdateBalanceConfig(DefaultBalanceConfig())
	segments := make(map[int64]*SegmentDataView, 10)
	segmentIDs := make([]int64, 0, 10)
	placements := make([]testSegmentPlacement, 0, 10)
	for i := int64(0); i < 10; i++ {
		segmentID := int64(101) + i
		nodeID := 1 + i%3
		segments[segmentID] = &SegmentDataView{SegmentID: segmentID, PartitionID: 1, LogicalSize: 10_000}
		segmentIDs = append(segmentIDs, segmentID)
		placements = append(placements, placement(segmentID, 1, nodeID, coordview.SegmentStateUp))
	}
	publishTestData(c, collectionID, version, segments, shardDataView("by-dev-rootcoord-dml_0_1v0", 1, segmentIDs...))
	c.PublishShard(shardID, upStats(version, placements...))
	publishTestNodes(c,
		&NodeInfo{NodeID: 1, Alive: true, ResourceGroup: "rg1"},
		&NodeInfo{NodeID: 2, Alive: true, ResourceGroup: "rg1"},
		&NodeInfo{NodeID: 3, Alive: true, ResourceGroup: "rg1"},
	)

	first := NewDefaultBalancePolicy().Plan(c, []qviews.ShardID{shardID})
	require.Contains(t, first.Prepares, shardID)
	assignments := assignmentsFromBuilder(first.Prepares[shardID])
	require.Len(t, distinctAssignmentNodes(assignments), 1)

	appliedPlacements := make([]testSegmentPlacement, 0, len(assignments))
	for segmentID, nodeID := range assignments {
		appliedPlacements = append(appliedPlacements, placement(segmentID, 1, nodeID, coordview.SegmentStateUp))
	}
	c.PublishShard(shardID, upStats(version, appliedPlacements...))

	second := NewDefaultBalancePolicy().Plan(c, []qviews.ShardID{shardID})

	assert.NotContains(t, second.Prepares, shardID)
}

func TestDefaultBalancePolicy_NodeLossPreservesSurvivingReusableSegments(t *testing.T) {
	const collectionID, replicaID int64 = 1, 10
	version := qviews.DataVersion{StreamingVersion: 1}
	shardID := qviews.ShardID{ReplicaID: replicaID, VChannel: "by-dev-rootcoord-dml_0_1v0"}
	cfg := cfgFor(collectionID, replicaID, []int64{1}, nil)
	c := newTestCache(cfg)
	c.UpdateBalanceConfig(DefaultBalanceConfig())
	publishTestData(c, collectionID, version, map[int64]*SegmentDataView{
		101: {SegmentID: 101, PartitionID: 1, LogicalSize: 100_000},
		102: {SegmentID: 102, PartitionID: 1, LogicalSize: 100_000},
	}, shardDataView("by-dev-rootcoord-dml_0_1v0", 1, 101, 102))
	c.PublishShard(shardID, upStats(
		version,
		placement(101, 1, 2, coordview.SegmentStateUp),
		placement(102, 1, 1, coordview.SegmentStateUp),
	))
	publishTestNodes(c,
		&NodeInfo{NodeID: 2, Alive: true, ResourceGroup: "rg1"},
		&NodeInfo{NodeID: 3, Alive: true, ResourceGroup: "rg1"},
	)

	plan := NewDefaultBalancePolicy().Plan(c, []qviews.ShardID{shardID})

	require.Contains(t, plan.Prepares, shardID)
	assignments := assignmentsFromBuilder(plan.Prepares[shardID])
	assert.Equal(t, int64(2), assignments[101], "the copy on the surviving node remains reusable")
	assert.Equal(t, int64(3), assignments[102], "only the segment on the failed node is redistributed")
}

func TestDefaultBalancePolicy_MandatorySameAssignmentStillEmits(t *testing.T) {
	const collectionID, replicaID int64 = 1, 10
	shardID := qviews.ShardID{ReplicaID: replicaID, VChannel: "by-dev-rootcoord-dml_0_1v0"}
	cfg := cfgFor(collectionID, replicaID, []int64{1}, nil)
	c := newTestCache(cfg)
	publishTestData(c, collectionID, qviews.DataVersion{StreamingVersion: 2}, map[int64]*SegmentDataView{
		101: {SegmentID: 101, PartitionID: 1, LogicalSize: 100_000},
	}, shardDataView("by-dev-rootcoord-dml_0_1v0", 1, 101))
	c.PublishShard(shardID, upStats(
		qviews.DataVersion{StreamingVersion: 1},
		placement(101, 1, 1, coordview.SegmentStateUp),
	))
	publishTestNodes(c,
		&NodeInfo{NodeID: 1, Alive: true, ResourceGroup: "rg1"},
		&NodeInfo{NodeID: 2, Alive: true, ResourceGroup: "rg1"},
	)

	publishBackgroundRows(c, map[int64]int64{2: 200_000})

	plan := NewDefaultBalancePolicy().Plan(c, []qviews.ShardID{shardID})

	require.Contains(t, plan.Prepares, shardID)
	assert.Equal(t, int64(1), assignmentsFromBuilder(plan.Prepares[shardID])[101])
}

func TestDefaultBalancePolicy_MandatoryPrecedesLargerOptionalShard(t *testing.T) {
	config := DefaultBalanceConfig()
	config.ResourceGroupAbsoluteTolerance = 1
	config.CollectionConcentrationWeight = 0
	config.MoveCostPerUnit, config.FanoutWeight = 0, 0
	c := balancercache.New(config)
	mandatory, optional := cacheShard(1, 10), cacheShard(2, 20)
	c.PublishLoadConfig(1, cfgFor(1, 10, []int64{1}, nil), 1)
	c.PublishLoadConfig(2, cfgFor(2, 20, []int64{1}, nil), 1)
	c.PublishDataView(1, cacheData(1, mandatory.VChannel, 100))
	c.PublishDataView(2, cacheData(2, optional.VChannel, 200))
	c.PublishShard(optional, withSegmentRows(testShardStats(ver(1, 0, 1), 1, placement(2000, 1, 1, coordview.SegmentStateUp)), map[int64]int64{2000: 200}))
	publishTestNodes(c, &NodeInfo{NodeID: 1, Alive: true, ResourceGroup: "rg1"}, &NodeInfo{NodeID: 2, Alive: true, ResourceGroup: "rg1"})
	publishBackgroundRows(c, map[int64]int64{1: 60})

	for _, dirty := range [][]qviews.ShardID{{optional, mandatory}, {mandatory, optional, mandatory}} {
		plan := NewDefaultBalancePolicy().Plan(c, dirty)
		require.Empty(t, plan.Retries)
		require.Len(t, plan.Prepares, 1)
		require.Contains(t, plan.Prepares, mandatory)
		require.Equal(t, map[int64]int64{1000: 2}, assignmentsFromBuilder(plan.Prepares[mandatory]))
		require.NotContains(t, plan.Prepares, optional, "mandatory adds 100 rows on node 2 before optional evaluates its 60-vs-100 baseline")
		require.Equal(t, int64(260), c.GetNode(1).Info().UpLogicalSize)
		require.Zero(t, c.GetNode(2).Info().UpLogicalSize, "predictions must not be published as actual load")
	}
}

func TestDefaultBalancePolicy_LargerShardPrecedesSmallerShard(t *testing.T) {
	config := DefaultBalanceConfig()
	config.ResourceGroupAbsoluteTolerance = 1
	config.CollectionConcentrationWeight = 0
	config.MoveCostPerUnit, config.FanoutWeight = 0, 0
	c := balancercache.New(config)
	small, large := cacheShard(1, 10), cacheShard(2, 22)
	requirePrefersNodeTwo(t, 1, small)
	requirePrefersNodeTwo(t, 2, large)
	c.PublishLoadConfig(1, cfgFor(1, 10, []int64{1}, nil), 1)
	c.PublishLoadConfig(2, cfgFor(2, 22, []int64{1}, nil), 1)
	c.PublishDataView(1, cacheData(1, small.VChannel, 100))
	c.PublishDataView(2, cacheData(2, large.VChannel, 200))
	publishTestNodes(c, &NodeInfo{NodeID: 1, Alive: true, ResourceGroup: "rg1"}, &NodeInfo{NodeID: 2, Alive: true, ResourceGroup: "rg1"})
	for _, dirty := range [][]qviews.ShardID{{small, large}, {large, small}} {
		plan := NewDefaultBalancePolicy().Plan(c, dirty)
		require.Empty(t, plan.Retries)
		require.Len(t, plan.Prepares, 2)
		require.Equal(t, map[int64]int64{2000: 2}, assignmentsFromBuilder(plan.Prepares[large]))
		require.Equal(t, map[int64]int64{1000: 1}, assignmentsFromBuilder(plan.Prepares[small]))
	}
}

func TestReleaseControlDistinguishesCollectionAndReplicaRemoval(t *testing.T) {
	for _, collectionReleased := range []bool{false, true} {
		t.Run(map[bool]string{false: "replica removed", true: "collection released"}[collectionReleased], func(t *testing.T) {
			shard := cacheShard(1, 10)
			c := newTestCache(cfgFor(1, 11, nil, nil))    // Replica 10 is no longer desired.
			c.PublishShard(shard, testShardStats(nil, 0)) // SN-only Down still needs cleanup.
			target := cacheShard(1, 11)
			c.PublishDataView(1, cacheData(1, target.VChannel))
			c.PublishShard(target, testShardStats(ver(1, 0, 1), 1))
			if collectionReleased {
				c.PublishLoadConfig(1, nil, 2)
			}
			plan := NewDefaultBalancePolicy().Plan(c, []qviews.ShardID{shard})
			if collectionReleased {
				require.Empty(t, plan.Releases)
			} else {
				require.Contains(t, plan.Releases, shard)
			}
		})
	}
}

func TestSplitPrewarmAndDrainingCoLocationMustAndOptimize(t *testing.T) {
	const collectionID, replicaID int64 = 1, 10
	// Choose vchannel names where T1/T2 sort lexicographically BEFORE parent S so
	// in-batch planning order must explicitly prioritize parent S over split children.
	srcID := qviews.ShardID{ReplicaID: replicaID, VChannel: "by-dev-rootcoord-dml_2_1v0"}
	t1ID := qviews.ShardID{ReplicaID: replicaID, VChannel: "by-dev-rootcoord-dml_0_1v1"}
	t2ID := qviews.ShardID{ReplicaID: replicaID, VChannel: "by-dev-rootcoord-dml_1_1v2"}

	makeSegments := func() map[int64]*SegmentDataView {
		return map[int64]*SegmentDataView{
			101: {SegmentID: 101, PartitionID: 1, LogicalSize: 300_000},
		}
	}

	t.Run("in-batch initial load co-locates T1 and T2 on S node", func(t *testing.T) {
		c := newTestCache(cfgFor(collectionID, replicaID, []int64{1}, nil))
		publishTestNodes(c,
			&NodeInfo{NodeID: 1, Alive: true, ResourceGroup: "rg1"},
			&NodeInfo{NodeID: 2, Alive: true, ResourceGroup: "rg1"},
		)
		prewarmSS := &viewpb.SplitSource{ParentVchannel: srcID.VChannel, SwitchTimetick: 0}
		publishTestData(c, collectionID, qviews.DataVersion{StreamingVersion: 2}, makeSegments(),
			splitShardDataView(t1ID.VChannel, prewarmSS, 1, 101),
			splitShardDataView(t2ID.VChannel, prewarmSS, 1, 101),
			shardDataView(srcID.VChannel, 1, 101),
		)

		plan := NewDefaultBalancePolicy().Plan(c, []qviews.ShardID{t1ID, t2ID, srcID})
		require.Len(t, plan.Prepares, 3)
		srcAssign := assignmentsFromBuilder(plan.Prepares[srcID])
		require.Equal(t, srcAssign, assignmentsFromBuilder(plan.Prepares[t1ID]))
		require.Equal(t, srcAssign, assignmentsFromBuilder(plan.Prepares[t2ID]))
	})

	t.Run("prewarm must, steady-state optimize, and draining keep S/T1/T2 co-located", func(t *testing.T) {
		cfg := policyTestConfig()
		cfg.OptimizationEnabled = true
		cfg.ResourceGroupAbsoluteTolerance = 10_000
		cfg.ResourceGroupRelativeTolerance = 0.05
		c := balancercache.New(cfg)
		c.PublishLoadConfig(collectionID, cfgFor(collectionID, replicaID, []int64{1}, nil), 1)
		publishTestNodes(c,
			&NodeInfo{NodeID: 1, Alive: true, ResourceGroup: "rg1"},
			&NodeInfo{NodeID: 2, Alive: true, ResourceGroup: "rg1"},
		)

		// 1. S is serving Up on Node 1 at DataVersion 1 while Node 2 is completely empty.
		dv1 := qviews.DataVersion{StreamingVersion: 1}
		sStats := withSegmentRows(upStats(dv1, placement(101, 1, 1, coordview.SegmentStateUp)), map[int64]int64{101: 300_000})
		sStats.Resources = map[int64]map[coordview.ResourceKey]struct{}{
			1: {{PartitionID: 1, SegmentID: 101, DataVersion: dv1, LoadInfoVersion: 1}: {}},
		}
		c.PublishShard(srcID, sStats)

		// 2. DataView advances to DataVersion 2 with standby prewarm targets T1 and T2.
		dv2 := qviews.DataVersion{StreamingVersion: 2}
		prewarmSS := &viewpb.SplitSource{ParentVchannel: srcID.VChannel, SwitchTimetick: 0}
		publishTestData(c, collectionID, dv2, makeSegments(),
			shardDataView(srcID.VChannel, 1, 101),
			splitShardDataView(t1ID.VChannel, prewarmSS, 1, 101),
			splitShardDataView(t2ID.VChannel, prewarmSS, 1, 101),
		)
		require.Equal(t, int64(300_000), c.GetCollection(collectionID).LoadedSize())
		require.Equal(t, int64(300_000), c.GetResourceGroup("rg1").Demand(2))

		policy := NewDefaultBalancePolicy()
		plan := policy.Plan(c, []qviews.ShardID{t1ID, t2ID})
		require.Equal(t, map[int64]int64{101: 1}, assignmentsFromBuilder(plan.Prepares[t1ID]))
		require.Equal(t, map[int64]int64{101: 1}, assignmentsFromBuilder(plan.Prepares[t2ID]))

		// 3. Bring S, T1, T2 all Up at DataVersion 2 on Node 1 (deduplicated TargetLogicalSize on Node 1 = 300k vs 0 on Node 2).
		// Periodic actionMayOptimize must NOT migrate S, T1, or T2 away onto empty Node 2.
		dv2Stats := func(prewarm bool) *coordview.ShardStats {
			st := withSegmentRows(upStats(dv2, placement(101, 1, 1, coordview.SegmentStateUp)), map[int64]int64{101: 300_000})
			st.UpSplitPrewarm = prewarm
			st.Resources = map[int64]map[coordview.ResourceKey]struct{}{
				1: {{PartitionID: 1, SegmentID: 101, DataVersion: dv2, LoadInfoVersion: 1}: {}},
			}
			return st
		}
		c.PublishShard(srcID, dv2Stats(false))
		c.PublishShard(t1ID, dv2Stats(true))
		c.PublishShard(t2ID, dv2Stats(true))
		require.Equal(t, int64(300_000), c.GetNode(1).TargetSize())
		require.Equal(t, int64(300_000), c.GetCollection(collectionID).ReplicaSize(replicaID, 1))
		require.Zero(t, c.GetNode(2).TargetSize())

		optPlan := policy.Plan(c, []qviews.ShardID{srcID, t1ID, t2ID})
		require.Empty(t, optPlan.Prepares, "actionMayOptimize must keep co-located S/T1/T2 together on Node 1")

		// 4. Cutover Draining (SwitchTimetick = 50, S removed from DataView while S view remains resident on Node 1).
		dv3 := qviews.DataVersion{StreamingVersion: 3}
		drainSS := &viewpb.SplitSource{ParentVchannel: srcID.VChannel, SwitchTimetick: 50}
		publishTestData(c, collectionID, dv3, makeSegments(),
			splitShardDataView(t1ID.VChannel, drainSS, 1, 101),
			splitShardDataView(t2ID.VChannel, drainSS, 1, 101),
		)
		drainPlan := policy.Plan(c, []qviews.ShardID{t1ID, t2ID})
		require.Equal(t, map[int64]int64{101: 1}, assignmentsFromBuilder(drainPlan.Prepares[t1ID]))
		require.Equal(t, map[int64]int64{101: 1}, assignmentsFromBuilder(drainPlan.Prepares[t2ID]))
	})

	t.Run("parent UpPlacement fallback when parent Target is nil", func(t *testing.T) {
		c := newTestCache(cfgFor(collectionID, replicaID, []int64{1}, nil))
		publishTestNodes(c,
			&NodeInfo{NodeID: 1, Alive: true, ResourceGroup: "rg1"},
			&NodeInfo{NodeID: 2, Alive: true, ResourceGroup: "rg1"},
			&NodeInfo{NodeID: 3, Alive: true, Stopping: true, ResourceGroup: "rg1"},
		)
		dv1 := qviews.DataVersion{StreamingVersion: 1}
		sStats := withSegmentRows(
			upStats(
				dv1,
				placement(101, 1, 3, coordview.SegmentStateUp),
				placement(102, 1, 1, coordview.SegmentStateUp),
			),
			map[int64]int64{101: 100_000, 102: 300_000},
		)
		sStats.Resources = map[int64]map[coordview.ResourceKey]struct{}{
			1: {{PartitionID: 1, SegmentID: 102, DataVersion: dv1, LoadInfoVersion: 1}: {}},
		}
		c.PublishShard(srcID, sStats)
		// Suspending replica activity clears S.Target() while leaving S.Stats().UpPlacement intact.
		c.PublishReplicaActivity(c.GetCollection(collectionID), map[int64]bool{replicaID: false})
		require.Nil(t, c.GetCollection(collectionID).GetShard(srcID).Target())

		dv2 := qviews.DataVersion{StreamingVersion: 2}
		prewarmSS := &viewpb.SplitSource{ParentVchannel: srcID.VChannel, SwitchTimetick: 0}
		segs := map[int64]*SegmentDataView{
			101: {SegmentID: 101, PartitionID: 1, LogicalSize: 100_000},
			102: {SegmentID: 102, PartitionID: 1, LogicalSize: 300_000},
		}
		publishTestData(c, collectionID, dv2, segs,
			shardDataView(srcID.VChannel, 1, 101, 102),
			splitShardDataView(t1ID.VChannel, prewarmSS, 1, 101, 102),
		)

		pc := newPlanningContext(c)
		pc.targets[replicaID] = []int64{1, 2}
		res := allocate(pc, t1ID, map[int64]int64{}, false)
		require.NotNil(t, res)
		require.Equal(t, int64(1), res.assignments[102], "alive segment 102 must preserve parent UpPlacement on Node 1")
		require.NotEqual(t, int64(3), res.assignments[101], "segment 101 on stopping Node 3 must relocate to an alive node")
	})

	t.Run("2-QN imbalanced disjoint split family keeps co-location and 1x TargetLogicalSize across lifecycle", func(t *testing.T) {
		cfg := policyTestConfig()
		cfg.OptimizationEnabled = true
		cfg.ResourceGroupAbsoluteTolerance = 10_000
		cfg.ResourceGroupRelativeTolerance = 0.05
		c := balancercache.New(cfg)
		t.Cleanup(c.Close)
		c.PublishLoadConfig(collectionID, cfgFor(collectionID, replicaID, []int64{1}, nil), 1)
		publishTestNodes(c,
			&NodeInfo{NodeID: 1, Alive: true, ResourceGroup: "rg1"},
			&NodeInfo{NodeID: 2, Alive: true, ResourceGroup: "rg1"},
		)

		// Unrelated Collection 2 has 400k on Node 2 (so 1x load on Node 1 = 800k vs 400k on Node 2,
		// whereas 2x inflation on Node 1 = 1600k would falsely make Collection 3 pile onto Node 2 or evict).
		const otherCollID, otherRepID int64 = 2, 20
		otherShard := qviews.ShardID{ReplicaID: otherRepID, VChannel: "by-dev-rootcoord-dml_0_2v0"}
		c.PublishLoadConfig(otherCollID, cfgFor(otherCollID, otherRepID, []int64{1}, nil), 1)
		dvOther := qviews.DataVersion{StreamingVersion: 1}
		publishTestData(c, otherCollID, dvOther, map[int64]*SegmentDataView{
			201: {SegmentID: 201, PartitionID: 1, LogicalSize: 800_000},
		}, shardDataView(otherShard.VChannel, 1, 201))
		c.PublishShard(otherShard, withSegmentRows(upStats(dvOther, placement(201, 1, 2, coordview.SegmentStateUp)), map[int64]int64{201: 800_000}))

		// Unrelated Collection 3 has 50k on Node 1: if Node 1 were inflated to 1.6M (vs 800k on Node 2),
		// Collection 3 would migrate off Node 1 onto Node 2; at true 1x (850k vs 800k, within 5% of mean 825k + 10k), it stays put!
		const probeCollID, probeRepID int64 = 3, 30
		probeShard := qviews.ShardID{ReplicaID: probeRepID, VChannel: "by-dev-rootcoord-dml_0_3v0"}
		c.PublishLoadConfig(probeCollID, cfgFor(probeCollID, probeRepID, []int64{1}, nil), 1)
		publishTestData(c, probeCollID, dvOther, map[int64]*SegmentDataView{
			301: {SegmentID: 301, PartitionID: 1, LogicalSize: 10_000},
		}, shardDataView(probeShard.VChannel, 1, 301))
		c.PublishShard(probeShard, withSegmentRows(upStats(dvOther, placement(301, 1, 1, coordview.SegmentStateUp)), map[int64]int64{301: 10_000}))

		disjointSegs := func() map[int64]*SegmentDataView {
			return map[int64]*SegmentDataView{
				101: {SegmentID: 101, PartitionID: 1, LogicalSize: 400_000},
				102: {SegmentID: 102, PartitionID: 1, LogicalSize: 400_000},
			}
		}

		// Stage 1: S only on QN 1 with two 400k segments (101, 102).
		dv1 := qviews.DataVersion{StreamingVersion: 1}
		publishTestData(c, collectionID, dv1, disjointSegs(), shardDataView(srcID.VChannel, 1, 101, 102))
		sStats1 := withSegmentRows(upStats(dv1,
			placement(101, 1, 1, coordview.SegmentStateUp),
			placement(102, 1, 1, coordview.SegmentStateUp),
		), map[int64]int64{101: 400_000, 102: 400_000})
		sStats1.Resources = map[int64]map[coordview.ResourceKey]struct{}{
			1: {
				{PartitionID: 1, SegmentID: 101, DataVersion: dv1, LoadInfoVersion: 1}: {},
				{PartitionID: 1, SegmentID: 102, DataVersion: dv1, LoadInfoVersion: 1}: {},
			},
		}
		c.PublishShard(srcID, sStats1)
		require.Equal(t, int64(810_000), c.GetNode(1).TargetSize())
		require.Equal(t, int64(800_000), c.GetCollection(collectionID).ReplicaSize(replicaID, 1))

		// Also verify pure imbalanced 2-QN (without background on Node 2) during Prewarm + Optimize.
		imbalancedCache := balancercache.New(cfg)
		t.Cleanup(imbalancedCache.Close)
		imbalancedCache.PublishLoadConfig(collectionID, cfgFor(collectionID, replicaID, []int64{1}, nil), 1)
		publishTestNodes(imbalancedCache,
			&NodeInfo{NodeID: 1, Alive: true, ResourceGroup: "rg1"},
			&NodeInfo{NodeID: 2, Alive: true, ResourceGroup: "rg1"},
		)
		imbalancedCache.PublishShard(srcID, sStats1)

		prewarmSS := &viewpb.SplitSource{ParentVchannel: srcID.VChannel, SwitchTimetick: 0}
		dv2 := qviews.DataVersion{StreamingVersion: 2}
		for _, targetCache := range []*balancercache.Cache{c, imbalancedCache} {
			publishTestData(targetCache, collectionID, dv2, disjointSegs(),
				shardDataView(srcID.VChannel, 1, 101, 102),
				splitShardDataView(t1ID.VChannel, prewarmSS, 1, 101),
				splitShardDataView(t2ID.VChannel, prewarmSS, 1, 102),
			)
		}

		policy := NewDefaultBalancePolicy()
		// Imbalanced 2-QN (800k on QN1, 0 on QN2): T1 and T2 co-locate on QN1 across actionMust and actionMayOptimize!
		imbMust := policy.Plan(imbalancedCache, []qviews.ShardID{t1ID, t2ID, srcID})
		require.Equal(t, map[int64]int64{101: 1, 102: 1}, assignmentsFromBuilder(imbMust.Prepares[srcID]))
		require.Equal(t, map[int64]int64{101: 1}, assignmentsFromBuilder(imbMust.Prepares[t1ID]))
		require.Equal(t, map[int64]int64{102: 1}, assignmentsFromBuilder(imbMust.Prepares[t2ID]))

		upAt := func(dv qviews.DataVersion, prewarm bool, segSizes map[int64]int64) *coordview.ShardStats {
			var pls []testSegmentPlacement
			res := make(map[coordview.ResourceKey]struct{}, len(segSizes))
			for segID := range segSizes {
				pls = append(pls, placement(segID, 1, 1, coordview.SegmentStateUp))
				res[coordview.ResourceKey{PartitionID: 1, SegmentID: segID, DataVersion: dv, LoadInfoVersion: 1}] = struct{}{}
			}
			st := withSegmentRows(upStats(dv, pls...), segSizes)
			st.UpSplitPrewarm = prewarm
			st.Resources = map[int64]map[coordview.ResourceKey]struct{}{1: res}
			return st
		}

		for _, targetCache := range []*balancercache.Cache{c, imbalancedCache} {
			targetCache.PublishShard(srcID, upAt(dv2, false, map[int64]int64{101: 400_000, 102: 400_000}))
			targetCache.PublishShard(t1ID, upAt(dv2, true, map[int64]int64{101: 400_000}))
			targetCache.PublishShard(t2ID, upAt(dv2, true, map[int64]int64{102: 400_000}))
		}
		require.Equal(t, int64(800_000), imbalancedCache.GetNode(1).TargetSize())
		require.Zero(t, imbalancedCache.GetNode(2).TargetSize())
		require.Empty(t, policy.Plan(imbalancedCache, []qviews.ShardID{t1ID, srcID, t2ID}).Prepares,
			"actionMayOptimize must keep S/T1/T2 co-located on QN1 even when QN2 is completely empty")

		// Stage 2 check on c with unrelated collections: 1x TargetLogicalSize (810k) prevents evicting probeShard!
		require.Equal(t, int64(810_000), c.GetNode(1).TargetSize())
		require.Equal(t, int64(800_000), c.GetCollection(collectionID).ReplicaSize(replicaID, 1))
		require.Empty(t, policy.Plan(c, []qviews.ShardID{probeShard, t1ID, srcID, t2ID}).Prepares)

		// Stage 3: S + switched T1/T2 (Draining).
		dv3 := qviews.DataVersion{StreamingVersion: 3}
		drainSS := &viewpb.SplitSource{ParentVchannel: srcID.VChannel, SwitchTimetick: 100}
		publishTestData(c, collectionID, dv3, disjointSegs(),
			splitShardDataView(t1ID.VChannel, drainSS, 1, 101),
			splitShardDataView(t2ID.VChannel, drainSS, 1, 102),
		)
		drainPlan := policy.Plan(c, []qviews.ShardID{t1ID, t2ID, probeShard})
		require.Equal(t, map[int64]int64{101: 1}, assignmentsFromBuilder(drainPlan.Prepares[t1ID]))
		require.Equal(t, map[int64]int64{102: 1}, assignmentsFromBuilder(drainPlan.Prepares[t2ID]))
		require.NotContains(t, drainPlan.Prepares, probeShard)

		c.PublishShard(t1ID, upAt(dv3, false, map[int64]int64{101: 400_000}))
		c.PublishShard(t2ID, upAt(dv3, false, map[int64]int64{102: 400_000}))
		require.Equal(t, int64(810_000), c.GetNode(1).TargetSize())
		require.Equal(t, int64(800_000), c.GetCollection(collectionID).ReplicaSize(replicaID, 1))
		require.Empty(t, policy.Plan(c, []qviews.ShardID{t1ID, t2ID, probeShard}).Prepares)

		// Stage 4: Release S -> T1 + T2 stay at exact 800k (Node 1 = 810k).
		c.PublishShard(srcID, nil)
		require.Equal(t, int64(810_000), c.GetNode(1).TargetSize())
		require.Equal(t, int64(800_000), c.GetCollection(collectionID).ReplicaSize(replicaID, 1))

		// Stage 5: Post-drain T1/T2 (SplitSource == nil) -> still exact 800k (Node 1 = 810k).
		dv4 := qviews.DataVersion{StreamingVersion: 4}
		publishTestData(c, collectionID, dv4, disjointSegs(),
			shardDataView(t1ID.VChannel, 1, 101),
			shardDataView(t2ID.VChannel, 1, 102),
		)
		postPlan := policy.Plan(c, []qviews.ShardID{t1ID, t2ID, probeShard})
		require.Equal(t, map[int64]int64{101: 1}, assignmentsFromBuilder(postPlan.Prepares[t1ID]))
		require.Equal(t, map[int64]int64{102: 1}, assignmentsFromBuilder(postPlan.Prepares[t2ID]))
		require.NotContains(t, postPlan.Prepares, probeShard)
	})

	t.Run("NEW-M2 post-prewarm flushed segment on S inherits S QN at SwitchShardSplit when T1 has original != nil", func(t *testing.T) {
		c := newTestCache(cfgFor(collectionID, replicaID, []int64{1}, nil))
		t.Cleanup(c.Close)
		publishTestNodes(c,
			&NodeInfo{NodeID: 1, Alive: true, ResourceGroup: "rg1"},
			&NodeInfo{NodeID: 2, Alive: true, ResourceGroup: "rg1"},
		)

		// Prewarm at dv2: T1 already has original = {101: 1} (non-nil!) on Node 1, while Node 2 is empty.
		dv2 := qviews.DataVersion{StreamingVersion: 2}
		t1Stats := withSegmentRows(upStats(dv2, placement(101, 1, 1, coordview.SegmentStateUp)), map[int64]int64{101: 400_000})
		t1Stats.UpSplitPrewarm = true
		c.PublishShard(t1ID, t1Stats)
		require.NotNil(t, c.GetCollection(collectionID).GetShard(t1ID).Target())

		// Between Prewarming and Switching, S flushed segment 103 (300k) on Node 1 -> S has {101: 1, 103: 1}.
		dv25 := qviews.DataVersion{StreamingVersion: 3}
		sStats := withSegmentRows(upStats(dv25,
			placement(101, 1, 1, coordview.SegmentStateUp),
			placement(103, 1, 1, coordview.SegmentStateUp),
		), map[int64]int64{101: 400_000, 103: 300_000})
		sStats.Resources = map[int64]map[coordview.ResourceKey]struct{}{
			1: {
				{PartitionID: 1, SegmentID: 101, DataVersion: dv25, LoadInfoVersion: 1}: {},
				{PartitionID: 1, SegmentID: 103, DataVersion: dv25, LoadInfoVersion: 1}: {},
			},
		}
		c.PublishShard(srcID, sStats)

		// At SwitchShardSplit (dv4), S is removed from DataView and T1 contains [101, 103].
		// Even though Node 2 is completely empty (0 rows vs 700k on Node 1) and T1 already has original != nil,
		// segment 103 must fall back to parentOriginal and inherit Node 1!
		dv4 := qviews.DataVersion{StreamingVersion: 4}
		drainSS := &viewpb.SplitSource{ParentVchannel: srcID.VChannel, SwitchTimetick: 100}
		publishTestData(c, collectionID, dv4, map[int64]*SegmentDataView{
			101: {SegmentID: 101, PartitionID: 1, LogicalSize: 400_000},
			103: {SegmentID: 103, PartitionID: 1, LogicalSize: 300_000},
		}, splitShardDataView(t1ID.VChannel, drainSS, 1, 101, 103))

		plan := NewDefaultBalancePolicy().Plan(c, []qviews.ShardID{t1ID})
		require.Contains(t, plan.Prepares, t1ID)
		require.Equal(t, map[int64]int64{101: 1, 103: 1}, assignmentsFromBuilder(plan.Prepares[t1ID]))
	})

	t.Run("boundedBatch orders parent ahead of split children in Plan and Reconcile", func(t *testing.T) {
		cfg := policyTestConfig()
		cfg.ShardBatchSize = 2
		c := balancercache.New(cfg)
		t.Cleanup(c.Close)
		c.PublishLoadConfig(collectionID, cfgFor(collectionID, replicaID, []int64{1}, nil), 1)
		publishTestNodes(c,
			&NodeInfo{NodeID: 1, Alive: true, ResourceGroup: "rg1"},
			&NodeInfo{NodeID: 2, Alive: true, ResourceGroup: "rg1"},
		)
		prewarmSS := &viewpb.SplitSource{ParentVchannel: srcID.VChannel, SwitchTimetick: 0}
		dv2 := qviews.DataVersion{StreamingVersion: 1, CompactVersion: 1}
		publishTestData(c, collectionID, dv2, map[int64]*SegmentDataView{
			101: {SegmentID: 101, PartitionID: 1, LogicalSize: 400_000},
			102: {SegmentID: 102, PartitionID: 1, LogicalSize: 400_000},
		},
			splitShardDataView(t1ID.VChannel, prewarmSS, 1, 101),
			splitShardDataView(t2ID.VChannel, prewarmSS, 1, 102),
			shardDataView(srcID.VChannel, 1, 101, 102),
		)

		// 1. Direct boundedBatch = true Plan with children passed ahead of parent S.
		bounded := newPlanningContext(c)
		bounded.boundedBatch = true
		plan := NewDefaultBalancePolicy().Plan(bounded, []qviews.ShardID{t1ID, t2ID, srcID})
		require.Len(t, plan.Prepares, 3)
		srcAssign := assignmentsFromBuilder(plan.Prepares[srcID])
		require.Equal(t, map[int64]int64{101: srcAssign[101]}, assignmentsFromBuilder(plan.Prepares[t1ID]))
		require.Equal(t, map[int64]int64{102: srcAssign[102]}, assignmentsFromBuilder(plan.Prepares[t2ID]))

		// 2. End-to-end DefaultBalancer Reconcile with ShardBatchSize = 2 when S already had an Up view at dv1
		// (so raw priority of S would be -10 < T1/T2's 0 without parent priority elevation & ordering!).
		reg := emptyRegistry(t)
		t.Cleanup(reg.RegisterPublicationListener(c.PublishShard))
		c.PublishShard(srcID, withSegmentRows(upStats(qviews.DataVersion{StreamingVersion: 1},
			placement(101, 1, 1, coordview.SegmentStateUp),
		), map[int64]int64{101: 400_000}))
		c.MarkReady()

		var plannedOrder []qviews.ShardID
		policy := NewDefaultBalancePolicy()
		b := NewDefaultBalancer(c, reg, balancePolicyFunc(func(r balancercache.Reader, ids []qviews.ShardID) *BalancePlan {
			plannedOrder = append(plannedOrder, ids...)
			return policy.Plan(r, ids)
		}), nil)

		b.Trigger(TriggerScope{DirtyShards: []qviews.ShardID{t1ID, t2ID, srcID}})
		require.NoError(t, b.Reconcile(t.Context()))
		require.NoError(t, b.Reconcile(t.Context()))
		require.Equal(t, srcID, plannedOrder[0], "parent S must be planned in the first bounded batch ahead of split children")
		require.NotNil(t, reg.Get(srcID))
		require.NotNil(t, reg.Get(t1ID))
		require.NotNil(t, reg.Get(t2ID))
		sPrep := reg.Get(srcID).Stats().PreparingPlacement.Assignments
		require.Equal(t, sPrep[101], reg.Get(t1ID).Stats().PreparingPlacement.Assignments[101])
		require.Equal(t, sPrep[102], reg.Get(t2ID).Stats().PreparingPlacement.Assignments[102])
	})

	t.Run("mixed shared and unshared segments plus capacity failure escape hatch", func(t *testing.T) {
		cfg := policyTestConfig()
		cfg.OptimizationEnabled = true
		cfg.ResourceGroupAbsoluteTolerance = 10_000
		cfg.ResourceGroupRelativeTolerance = 0.05
		c := balancercache.New(cfg)
		t.Cleanup(c.Close)
		c.PublishLoadConfig(collectionID, cfgFor(collectionID, replicaID, []int64{1}, nil), 1)
		publishTestNodes(c,
			&NodeInfo{NodeID: 1, Alive: true, ResourceGroup: "rg1"},
			&NodeInfo{NodeID: 2, Alive: true, ResourceGroup: "rg1"},
		)

		dv := qviews.DataVersion{StreamingVersion: 2}
		prewarmSS := &viewpb.SplitSource{ParentVchannel: srcID.VChannel, SwitchTimetick: 0}
		publishTestData(c, collectionID, dv, map[int64]*SegmentDataView{
			101: {SegmentID: 101, PartitionID: 1, LogicalSize: 400_000},
			105: {SegmentID: 105, PartitionID: 1, LogicalSize: 600_000},
		},
			shardDataView(srcID.VChannel, 1, 101, 105),
			splitShardDataView(t1ID.VChannel, prewarmSS, 1, 101),
		)

		sStats := withSegmentRows(upStats(dv,
			placement(101, 1, 1, coordview.SegmentStateUp),
			placement(105, 1, 1, coordview.SegmentStateUp),
		), map[int64]int64{101: 400_000, 105: 600_000})
		t1Stats := withSegmentRows(upStats(dv,
			placement(101, 1, 1, coordview.SegmentStateUp),
		), map[int64]int64{101: 400_000})
		t1Stats.UpSplitPrewarm = true
		c.PublishShard(srcID, sStats)
		c.PublishShard(t1ID, t1Stats)

		// S has both shared 101 (400k) and unshared 105 (600k) on Node 1 (Node 2 is empty):
		// optimize keeps shared 101 pinned on Node 1 while balancing unshared 105 onto Node 2!
		policy := NewDefaultBalancePolicy()
		plan := policy.Plan(c, []qviews.ShardID{srcID})
		require.Contains(t, plan.Prepares, srcID)
		sAssign := assignmentsFromBuilder(plan.Prepares[srcID])
		require.Equal(t, int64(1), sAssign[101], "shared segment 101 must remain co-located with T1 on Node 1")
		require.Equal(t, int64(2), sAssign[105], "unshared segment 105 remains movable to balance Node 2")

		// Capacity failure on Node 1 for segment 101 unpins 101 in pinnedToSharedNode and evaluates destination 2.
		failKey := coordview.FailureKey(1, 101, 0, 0, 1, dv)
		failedT1 := *t1Stats
		failedT1.HasUnrecoverable = true
		failedT1.FailedResources = map[int64]map[coordview.FailedResourceKey]coordview.ResourceFailure{
			1: {failKey: {Reason: viewpb.SegmentPerparingFailure_MemoryLimitExceeded, Version: *t1Stats.UpVersion}},
		}
		c.PublishShard(t1ID, &failedT1)
		// Force actionMust on T1 via dv3 to verify capacity-blocked shared node relocates cleanly to Node 2.
		dv3 := qviews.DataVersion{StreamingVersion: 3}
		publishTestData(c, collectionID, dv3, map[int64]*SegmentDataView{
			101: {SegmentID: 101, PartitionID: 1, LogicalSize: 400_000},
			105: {SegmentID: 105, PartitionID: 1, LogicalSize: 600_000},
		},
			shardDataView(srcID.VChannel, 1, 101, 105),
			splitShardDataView(t1ID.VChannel, prewarmSS, 1, 101),
		)
		failedT1dv3 := failedT1
		failedT1dv3.FailedResources = map[int64]map[coordview.FailedResourceKey]coordview.ResourceFailure{
			1: {coordview.FailureKey(1, 101, 0, 0, 1, dv3): {Reason: viewpb.SegmentPerparingFailure_MemoryLimitExceeded, Version: *t1Stats.UpVersion}},
		}
		c.PublishShard(t1ID, &failedT1dv3)
		mustPlan := policy.Plan(c, []qviews.ShardID{t1ID})
		require.Contains(t, mustPlan.Prepares, t1ID)
		require.Equal(t, int64(2), assignmentsFromBuilder(mustPlan.Prepares[t1ID])[101])

		// Also verify optional optimize with HasUnrecoverable + capacity failure exercises pinnedToSharedNode -> evaluate(dupDestRows).
		upFailed := withSegmentRows(upStats(dv3, placement(101, 1, 1, coordview.SegmentStateUp)), map[int64]int64{101: 400_000})
		upFailed.HasUnrecoverable = true
		upFailed.FailedResources = failedT1dv3.FailedResources
		c.PublishShard(t1ID, upFailed)
		_ = policy.Plan(c, []qviews.ShardID{t1ID})
	})
}
