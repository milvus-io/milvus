package balancer

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/views/coord/coordview"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

func TestFailedOptimizationReplacesAbandonedView(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		name := "disabled"
		if enabled {
			name = "blocked"
		}
		t.Run(name, func(t *testing.T) {
			c, id := optionalBalanceFixture()
			config := *c.GetBalanceConfig()
			config.OptimizationEnabled = enabled
			c.UpdateBalanceConfig(&config)
			stats := upStats(qviews.DataVersion{StreamingVersion: 1}, placement(1000, 1, 1, coordview.SegmentStateUp))
			stats.HasUnrecoverable = true
			key := coordview.FailureKey(1, 1000, 0, 0, stats.UpLoadInfoVersion, stats.UpVersion.DataVersion)
			stats.FailedResources = map[int64]map[coordview.FailedResourceKey]coordview.ResourceFailure{2: {key: {
				Reason: viewpb.SegmentPerparingFailure_MemoryLimitExceeded, ObservedAt: time.Now(), Version: *ver(1, 0, 2),
			}}}
			c.PublishShard(id, stats)
			policy := NewDefaultBalancePolicy()
			plan := policy.Plan(c, []qviews.ShardID{id})
			require.Contains(t, plan.Prepares, id, "abandoning an optional migration must retire its failed view")
			require.Equal(t, map[int64]int64{1000: 1}, assignmentsFromBuilder(plan.Prepares[id]))
			require.Equal(t, stats.UpLoadInfoVersion, plan.Prepares[id].Build().Meta.LoadInfoVersion)
			require.Empty(t, plan.Releases, "the serving shard must not be released")

			// Once the replacement is registered, wait for it rather than
			// creating another view on each reconcile.
			preparing := *stats
			preparing.PreparingVersion = ver(1, 0, 3)
			preparing.PreparingPlacement = stats.UpPlacement
			c.PublishShard(id, &preparing)
			require.Empty(t, policy.Plan(c, []qviews.ShardID{id}).Prepares)

			// Capacity history survives cleanup, but must not cause endless
			// identical replacement views.
			completed := *stats
			completed.HasUnrecoverable = false
			c.PublishShard(id, &completed)
			require.Empty(t, policy.Plan(c, []qviews.ShardID{id}).Prepares)
		})
	}
}

func TestFailedOptimizationStillHonorsRequiredVersions(t *testing.T) {
	for _, kind := range []string{"load config", "data", "schema"} {
		t.Run(kind, func(t *testing.T) {
			c, id := optionalBalanceFixture()
			stats := upStats(qviews.DataVersion{StreamingVersion: 1}, placement(1000, 1, 1, coordview.SegmentStateUp))
			stats.HasUnrecoverable = true
			c.PublishShard(id, stats)
			wantLoad, wantData, wantSchema := stats.UpLoadInfoVersion, stats.UpVersion.DataVersion, stats.UpSchemaVersion
			switch kind {
			case "load config":
				wantLoad++
				c.PublishLoadConfig(1, cfgFor(1, 10, nil, nil), wantLoad)
			case "data", "schema":
				data := cacheData(1, id.VChannel, 1)
				if kind == "data" {
					wantData.StreamingVersion++
					data.DataVersion = wantData
				} else {
					wantSchema++
					data.SchemaVersion = wantSchema
				}
				c.PublishDataView(1, data)
			}
			plan := NewDefaultBalancePolicy().Plan(c, []qviews.ShardID{id})
			require.Contains(t, plan.Prepares, id)
			meta := plan.Prepares[id].Build().Meta
			require.Equal(t, wantLoad, meta.LoadInfoVersion)
			require.Equal(t, wantData, qviews.FromProtoDataVersion(meta.Version.DataVersion))
			require.Equal(t, wantSchema, meta.SchemaVersion)
			require.Empty(t, plan.Releases)
		})
	}
}

func TestFailedOptimizationCleanupWhileTopologyConverges(t *testing.T) {
	c, id := optionalBalanceFixture()
	config := *c.GetBalanceConfig()
	config.OptimizationEnabled = true
	c.UpdateBalanceConfig(&config)
	stats := upStats(qviews.DataVersion{StreamingVersion: 1}, placement(1000, 1, 1, coordview.SegmentStateUp))
	stats.HasUnrecoverable = true
	c.PublishShard(id, stats)
	policy := NewDefaultBalancePolicy()
	refreshing := newPlanningContext(c)
	refreshing.deferOptimization = true
	plan := policy.Plan(refreshing, []qviews.ShardID{id})
	require.Contains(t, plan.Prepares, id, "topology convergence must not postpone failed-view cleanup")
	require.Equal(t, map[int64]int64{1000: 1}, assignmentsFromBuilder(plan.Prepares[id]))
	require.Empty(t, plan.Releases)

	// The same inputs without the convergence guard would justify migration.
	plan = policy.Plan(c, []qviews.ShardID{id})
	require.Contains(t, plan.Prepares, id)
	require.Equal(t, int64(2), assignmentsFromBuilder(plan.Prepares[id])[1000])
}
