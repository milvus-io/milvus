package balancer

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/views/coord/coordview"
	"github.com/milvus-io/milvus/internal/views/coord/coordview/syncer"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

func TestCapacityAllocationDoesNotResolveCollectionPerSegment(t *testing.T) {
	for _, mode := range []string{"initial", "retained", "failed"} {
		t.Run(mode, func(t *testing.T) {
			baseline := 0
			for _, nodes := range []int{2, 8} {
				for _, segments := range []int{1, 1000} {
					c := newTestCache(cfgFor(1, 10, []int64{1}, nil))
					id := cacheShard(1, 10)
					var targets []int64
					for n := int64(1); n <= int64(nodes); n++ {
						publishTestNodes(c, &NodeInfo{NodeID: n, Alive: true, ResourceGroup: "rg1"})
						targets = append(targets, n)
					}
					rows := make([]int64, segments)
					var placements []testSegmentPlacement
					for i := range rows {
						rows[i] = 1
						placements = append(placements, placement(1000+int64(i), 1, 1, coordview.SegmentStateUp))
					}
					c.PublishDataView(1, cacheData(1, id.VChannel, rows...))
					stats := &coordview.ShardStats{}
					if mode != "initial" {
						stats = upStats(qviews.DataVersion{StreamingVersion: 1}, placements...)
					}
					if mode == "failed" {
						key := coordview.FailedResourceKey{PartitionID: 1, SegmentID: 1000, DataVersion: qviews.DataVersion{StreamingVersion: 1}, LoadInfoVersion: 1}
						stats.FailedResources = map[int64]map[coordview.FailedResourceKey]coordview.ResourceFailure{1: {key: {Version: qviews.QueryViewVersion{DataVersion: key.DataVersion, QueryVersion: 1}}}}
					}
					c.PublishShard(id, stats)
					p := newPlanningContext(c)
					p.targets[10] = targets
					var original func(qviews.ShardID) (int64, bool)
					calls := 0
					patch := mockey.Mock(parseShardCollection).Origin(&original).To(func(id qviews.ShardID) (int64, bool) {
						calls++
						return original(id)
					}).Build()
					result := allocate(p, id, nil, false)
					patch.UnPatch()
					require.NotNil(t, result)
					require.Len(t, result.assignments, segments)
					if baseline == 0 {
						baseline = calls
					}
					require.Positive(t, baseline)
					require.Equal(t, baseline, calls, "lookup count must not grow with %d segments and %d nodes", segments, nodes)
				}
			}
		})
	}
}

func TestCapacityFailurePlacement(t *testing.T) {
	testCapacityFailurePlacement(t, viewpb.SegmentPerparingFailure_ResourceReservationFailed)
}

func TestCapacityFailureOverridesServingReuse(t *testing.T) {
	for _, tc := range []struct {
		name     string
		manifest int64
		schema   int32
		reason   viewpb.SegmentPerparingFailure_Reason
	}{
		{"StorageV2", 0, 0, viewpb.SegmentPerparingFailure_MemoryLimitExceeded},
		{"StorageV3 schema advance", 7, 1, viewpb.SegmentPerparingFailure_UnsupportedCapability},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := replicaCache(1, 2)
			id := cacheShard(1, 10)
			data := cacheData(1, id.VChannel, 100)
			data.SchemaVersion = tc.schema
			data.Shards[0].SegmentsBySize[0].ManifestVersion = tc.manifest
			c.PublishDataView(1, data)
			stats := upStats(data.DataVersion, placement(1000, 1, 1, coordview.SegmentStateUp))
			key := coordview.FailureKey(1, 1000, tc.manifest, tc.schema, stats.UpLoadInfoVersion, data.DataVersion)
			stats.FailedResources = map[int64]map[coordview.FailedResourceKey]coordview.ResourceFailure{
				1: {key: {Reason: tc.reason, Version: *ver(1, 0, 2)}},
			}
			c.PublishShard(id, stats)
			p := newPlanningContext(c)
			p.targets[id.ReplicaID] = []int64{1, 2}
			entries := p.DataViewForShard(id).SegmentsBySize
			ctx := newAllocationContext(p, id, nil, entries, 0)
			require.True(t, ctx.reusable[1000][1], "the old Up matches the coarse resource key")

			t.Run("mandatory", func(t *testing.T) {
				result := allocate(p, id, nil, false)
				require.NotNil(t, result)
				require.EqualValues(t, 2, result.assignments[1000])
			})
			t.Run("optional return", func(t *testing.T) {
				ctx.capacity = newCapacityPlacement(p, id, ctx.segments, stats.FailedResources)
				ctx.assign(entries, 2)
				_, allowed := ctx.capacityCost(entries, 1)
				require.False(t, allowed)
			})
		})
	}
}

func TestCapacityFailuresMoveTogetherAndRetainReadySibling(t *testing.T) {
	registry := emptyRegistry(t, func(_ context.Context, group syncer.SyncGroup) error {
		for node, views := range group.ViewsByNode {
			for _, view := range views {
				report := view.View.IntoProto()
				preparing := view.View.State() == qviews.QueryViewStatePreparing
				if preparing && node == qviews.NewQueryNode(1).Key() && report.Meta.LoadInfoVersion == 2 {
					report.Meta.State = viewpb.QueryViewState_QueryViewStateUnrecoverable
					report.QueryNode[0].Partitions[0].ReadySegmentIds = []int64{1001}
					report.QueryNode[0].FailedSegments = []*viewpb.SegmentPerparingFailure{
						{SegmentId: 1000, Reason: viewpb.SegmentPerparingFailure_MemoryLimitExceeded},
						{SegmentId: 1002, Reason: viewpb.SegmentPerparingFailure_DiskLimitExceeded},
					}
				} else if preparing {
					report.Meta.State = viewpb.QueryViewState_QueryViewStateReady
				}
				view.OnSyncResponse(qviews.NewQueryViewAtWorkNodeFromProto(report))
			}
		}
		return nil
	})
	c := replicaCache(1, 2)
	id := cacheShard(1, 10)
	data := cacheData(1, id.VChannel, 100, 100, 100)
	c.PublishDataView(1, data)
	t.Cleanup(registry.RegisterPublicationListener(c.PublishShard))
	mgr := registry.Ensure(id)
	builder := qviews.NewQueryViewAtCoordBuilderFromMetadata(id, qviews.QueryViewBuilderMetadata{
		CollectionID: 1, DataVersion: data.DataVersion,
	}).SetAssignments(map[int64]map[int64][]int64{1: {1: {1000, 1001, 1002}}})
	require.NoError(t, mgr.AddPreparing(t.Context(), builder.SetLoadInfoVersion(1)))
	require.Eventually(t, func() bool { return mgr.Stats().UpVersion != nil }, 5*time.Second, time.Millisecond)

	// Only the rejected segments should leave the serving layout on a required reload.
	c.PublishLoadConfig(1, cfgFor(1, 10, []int64{1}, nil), 2)
	require.NoError(t, mgr.AddPreparing(t.Context(), builder.SetLoadInfoVersion(2)))
	require.Eventually(t, func() bool { return mgr.Stats().HasUnrecoverable }, 5*time.Second, time.Millisecond)
	stats := mgr.Stats()
	require.Len(t, stats.FailedResources[1], 2)
	require.Contains(t, stats.Resources[1], coordview.ResourceKey{PartitionID: 1, SegmentID: 1001, DataVersion: data.DataVersion, LoadInfoVersion: 2})
	plan := NewDefaultBalancePolicy().Plan(c, []qviews.ShardID{id})
	require.Empty(t, plan.Releases)
	require.Contains(t, plan.Prepares, id)
	require.Equal(t, map[int64]int64{1000: 2, 1001: 1, 1002: 2}, assignmentsFromBuilder(plan.Prepares[id]))
}

func testCapacityFailurePlacement(t *testing.T, reason viewpb.SegmentPerparingFailure_Reason) {
	for _, oldUp := range []bool{false, true} {
		for _, alternative := range []bool{false, true} {
			t.Run(fmtCapacityCase(oldUp, alternative), func(t *testing.T) {
				id := qviews.ShardID{ReplicaID: 10, VChannel: "by-dev-rootcoord-dml_0_1v0"}
				c := newTestCache(cfgFor(1, 10, []int64{1}, nil))
				dv := qviews.DataVersion{StreamingVersion: 2}
				publishTestData(c, 1, dv, map[int64]*SegmentDataView{101: {SegmentID: 101, PartitionID: 1, LogicalSize: 10}}, shardDataView(id.VChannel, 1, 101))
				publishTestNodes(c, &NodeInfo{NodeID: 1, Alive: true, ResourceGroup: "rg1"})
				if alternative {
					publishTestNodes(c, &NodeInfo{NodeID: 2, Alive: true, ResourceGroup: "rg1"})
				}
				// Wrong-RG nodes are never alternatives, even with zero load.
				publishTestNodes(c, &NodeInfo{NodeID: 3, Alive: true, ResourceGroup: "other"})
				stats := &coordview.ShardStats{}
				if oldUp {
					stats = upStats(qviews.DataVersion{StreamingVersion: 1}, placement(101, 1, 10, coordview.SegmentStateUp))
				}
				c.PublishShard(id, stats)
				baselinePlan := NewDefaultBalancePolicy().Plan(c, []qviews.ShardID{id})
				require.Contains(t, baselinePlan.Prepares, id)
				baseline := assignmentsFromBuilder(baselinePlan.Prepares[id])[101]
				key := coordview.FailedResourceKey{PartitionID: 1, SegmentID: 101, DataVersion: dv, LoadInfoVersion: c.GetCollection(1).ConfigVersion()}
				stats.FailedResources = map[int64]map[coordview.FailedResourceKey]coordview.ResourceFailure{baseline: {key: {Reason: reason, Version: qviews.QueryViewVersion{DataVersion: dv, QueryVersion: 1}}}}
				c.PublishShard(id, stats)
				plan := NewDefaultBalancePolicy().Plan(c, []qviews.ShardID{id})
				require.Contains(t, plan.Prepares, id)
				require.Empty(t, plan.Releases)
				want := baseline
				if alternative {
					want = 3 - baseline
				}
				require.Equal(t, want, assignmentsFromBuilder(plan.Prepares[id])[101])
				// A failed different load identity must not poison the next one.
				key.LoadInfoVersion++
				stats.FailedResources = map[int64]map[coordview.FailedResourceKey]coordview.ResourceFailure{baseline: {key: {Reason: reason, Version: qviews.QueryViewVersion{DataVersion: dv, QueryVersion: 1}}}}
				c.PublishShard(id, stats)
				plan = NewDefaultBalancePolicy().Plan(c, []qviews.ShardID{id})
				require.Equal(t, baseline, assignmentsFromBuilder(plan.Prepares[id])[101])
			})
		}
	}
}

func fmtCapacityCase(up, alternative bool) string {
	name := "initial"
	if up {
		name = "handoff"
	}
	if alternative {
		return name + "/alternative"
	}
	return name + "/no-alternative"
}

func TestCapacityFailuresTryEveryEligibleNode(t *testing.T) {
	testCapacityFailuresTryEveryEligibleNode(t, viewpb.SegmentPerparingFailure_ResourceReservationFailed)
}

func testCapacityFailuresTryEveryEligibleNode(t *testing.T, reason viewpb.SegmentPerparingFailure_Reason) {
	id := qviews.ShardID{ReplicaID: 10, VChannel: "by-dev-rootcoord-dml_0_1v0"}
	c := newTestCache(cfgFor(1, 10, []int64{1}, nil))
	dv := qviews.DataVersion{StreamingVersion: 1}
	publishTestData(c, 1, dv, map[int64]*SegmentDataView{101: {SegmentID: 101, PartitionID: 1, LogicalSize: 10}}, shardDataView(id.VChannel, 1, 101))
	publishTestNodes(c, &NodeInfo{NodeID: 1, Alive: true, ResourceGroup: "rg1"},
		&NodeInfo{NodeID: 2, Alive: true, ResourceGroup: "rg1"}, &NodeInfo{NodeID: 3, Alive: true, ResourceGroup: "rg1"})
	key := coordview.FailedResourceKey{PartitionID: 1, SegmentID: 101, DataVersion: dv, LoadInfoVersion: c.GetCollection(1).ConfigVersion()}
	stats := &coordview.ShardStats{FailedResources: make(map[int64]map[coordview.FailedResourceKey]coordview.ResourceFailure)}
	policy := NewDefaultBalancePolicy()
	var firstRound []int64
	for attempt := range 6 {
		c.PublishShard(id, stats)
		plan := policy.Plan(c, []qviews.ShardID{id})
		require.Contains(t, plan.Prepares, id)
		chosen := assignmentsFromBuilder(plan.Prepares[id])[101]
		if attempt < 3 {
			require.NotContains(t, firstRound, chosen)
			firstRound = append(firstRound, chosen)
		} else {
			require.Equal(t, firstRound[attempt-3], chosen)
		}
		// Publish a fresh snapshot, just as the manager does after a rejection.
		copy := &coordview.ShardStats{FailedResources: make(map[int64]map[coordview.FailedResourceKey]coordview.ResourceFailure)}
		for node, failed := range stats.FailedResources {
			copy.FailedResources[node] = failed
		}
		copy.FailedResources[chosen] = map[coordview.FailedResourceKey]coordview.ResourceFailure{key: {Reason: reason, Version: qviews.QueryViewVersion{DataVersion: dv, QueryVersion: int64(attempt + 1)}}}
		stats = copy
	}
	require.ElementsMatch(t, []int64{1, 2, 3}, firstRound)
}
