package loadstatus

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/views/coord/coordview"
	"github.com/milvus-io/milvus/internal/views/coord/loadmgr"
	"github.com/milvus-io/milvus/internal/views/coord/loadmgr/loadmgrtest"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestQueryProgress(t *testing.T) {
	ctx := context.Background()
	store, err := loadmgr.RecoverLoadConfigStore(ctx, loadmgrtest.Dependencies(t))
	require.NoError(t, err)
	cfg := &loadmgr.LoadConfig{CollectionID: 1, Replicas: []*loadmgr.ReplicaAssignment{{ReplicaID: 10}, {ReplicaID: 11}}}
	require.NoError(t, store.Put(ctx, cfg))
	version := store.GetConfigVersion(1)
	stats := map[qviews.ShardID]*coordview.ShardStats{}
	var duringSnapshot func()
	patch := mockey.Mock((*coordview.ShardViewRegistry).SnapshotForShards).To(func(_ *coordview.ShardViewRegistry, _ []qviews.ShardID) *coordview.ShardViewSnapshot {
		if duringSnapshot != nil {
			duringSnapshot()
		}
		return coordview.NewShardViewSnapshot(1, stats)
	}).Build()
	defer patch.UnPatch()
	check := func(want bool) {
		t.Helper()
		require.Equal(t, want, GetForQuery(store, &coordview.ShardViewRegistry{}, 1, []string{"v0", "v1"}).Ready())
		require.False(t, Get(store, &coordview.ShardViewRegistry{}, 1, []string{"v0", "v1"}).Ready(), "query routing must not mark full loading complete")
	}
	check(false)
	stats[qviews.ShardID{ReplicaID: 10, VChannel: "v0"}] = &coordview.ShardStats{UpVersion: &qviews.QueryViewVersion{}, UpLoadInfoVersion: version}
	stats[qviews.ShardID{ReplicaID: 10, VChannel: "v1"}] = &coordview.ShardStats{PreparationFailure: &coordview.ViewPreparationFailure{LoadInfoVersion: version}}
	check(false) // The second replica may still serve v1.
	stats[qviews.ShardID{ReplicaID: 11, VChannel: "v1"}] = &coordview.ShardStats{PreparationFailure: &coordview.ViewPreparationFailure{LoadInfoVersion: version + 1}}
	check(false) // Failure for another load configuration is not applicable.
	stats[qviews.ShardID{ReplicaID: 11, VChannel: "v1"}].PreparationFailure.LoadInfoVersion = version
	check(true) // The query planner can now return v1's exact-schema failure.
	stats[qviews.ShardID{ReplicaID: 11, VChannel: "v1"}] = &coordview.ShardStats{UpVersion: &qviews.QueryViewVersion{}, UpLoadInfoVersion: version}
	check(true) // Different replicas may serve different channels.
	duringSnapshot = func() {
		cfg.LoadFields = []*viewpb.LoadFieldConfig{{FieldId: 100}}
		require.NoError(t, store.Put(ctx, cfg))
	}
	check(false)
}

func TestProgress(t *testing.T) {
	// Keep real persistence and versioning; mock the registry snapshot to
	// deterministically interleave a configuration write.
	ctx := context.Background()
	store, err := loadmgr.RecoverLoadConfigStore(ctx, loadmgrtest.Dependencies(t))
	require.NoError(t, err)
	cfg := &loadmgr.LoadConfig{CollectionID: 1, Replicas: []*loadmgr.ReplicaAssignment{{ReplicaID: 10}}}
	channels := []string{"v0", "v1"}
	stats := map[qviews.ShardID]*coordview.ShardStats{}
	var duringSnapshot func()
	patch := mockey.Mock((*coordview.ShardViewRegistry).SnapshotForShards).To(func(_ *coordview.ShardViewRegistry, shards []qviews.ShardID) *coordview.ShardViewSnapshot {
		current, _ := store.GetConfigWithVersion(1)
		require.Len(t, shards, len(channels)*len(current.Replicas))
		snapshot := coordview.NewShardViewSnapshot(1, stats)
		if duringSnapshot != nil {
			duringSnapshot()
		}
		return snapshot
	}).Build()
	defer patch.UnPatch()
	check := func(t *testing.T, want int64) Progress {
		t.Helper()
		p := Get(store, &coordview.ShardViewRegistry{}, 1, channels)
		require.Equal(t, want, p.Percentage())
		require.Equal(t, want == 100, p.Ready())
		return p
	}
	up := func(replica int64, channel string, version uint64) {
		stats[qviews.ShardID{ReplicaID: replica, VChannel: channel}] = &coordview.ShardStats{UpVersion: &qviews.QueryViewVersion{}, UpLoadInfoVersion: version}
	}
	require.Nil(t, check(t, 0).Config)
	require.NoError(t, store.Put(ctx, cfg))
	version := store.GetConfigVersion(1)
	check(t, 0)
	up(10, "v0", version)
	up(99, "unrelated", version)
	check(t, 50) // Missing v1 must remain in the denominator.
	stats[qviews.ShardID{ReplicaID: 10, VChannel: "v1"}] = &coordview.ShardStats{UpLoadInfoVersion: version}
	check(t, 50) // Preparing, without UpVersion.
	up(10, "v1", version)
	check(t, 100)
	// Load completion alone must not acknowledge a schema handoff.
	require.False(t, GetAtSchemaVersion(store, &coordview.ShardViewRegistry{}, 1, channels, 2).Ready())
	stats[qviews.ShardID{ReplicaID: 10, VChannel: "v0"}].UpSchemaVersion = 2
	require.Equal(t, int64(50), GetAtSchemaVersion(store, &coordview.ShardViewRegistry{}, 1, channels, 2).Percentage())
	stats[qviews.ShardID{ReplicaID: 10, VChannel: "v1"}].UpSchemaVersion = 3
	require.False(t, GetAtSchemaVersion(store, &coordview.ShardViewRegistry{}, 1, channels, 2).Ready(), "a different schema cannot complete this handoff")
	stats[qviews.ShardID{ReplicaID: 10, VChannel: "v1"}].UpBySchema = map[int32]coordview.SchemaUpView{2: {LoadInfoVersion: version}}
	require.True(t, GetAtSchemaVersion(store, &coordview.ShardViewRegistry{}, 1, channels, 2).Ready())
	require.False(t, GetAtSchemaVersion(store, &coordview.ShardViewRegistry{}, 1, channels, 0).Ready(), "schema zero is exact, not latest")
	require.False(t, GetAtVersions(store, &coordview.ShardViewRegistry{}, 1, channels, 0, qviews.DataVersion{}).Ready(), "a refresh cannot acknowledge an unpublished target instead of schema zero")
	for _, channel := range channels {
		stats[qviews.ShardID{ReplicaID: 10, VChannel: channel}].UpBySchema = map[int32]coordview.SchemaUpView{0: {LoadInfoVersion: version}}
	}
	require.True(t, GetAtSchemaVersion(store, &coordview.ShardViewRegistry{}, 1, channels, 0).Ready())
	require.True(t, GetAtVersions(store, &coordview.ShardViewRegistry{}, 1, channels, 0, qviews.DataVersion{}).Ready())
	require.False(t, GetAtVersions(store, &coordview.ShardViewRegistry{}, 1, channels, 0, qviews.DataVersion{StreamingVersion: 1}).Ready(), "schema coverage must also satisfy the refresh data fence")
	cfg.Replicas = append(cfg.Replicas, &loadmgr.ReplicaAssignment{ReplicaID: 11})
	require.NoError(t, store.Put(ctx, cfg))
	version = store.GetConfigVersion(1)
	check(t, 0) // Neither old Up view acknowledges the replica change yet.
	up(10, "v0", version)
	up(10, "v1", version)
	check(t, 50) // Newly configured replica has no registry entry.
	up(11, "v0", version)
	check(t, 75)
	up(11, "v1", version)
	check(t, 100)
	cfg.LoadFields = []*viewpb.LoadFieldConfig{{FieldId: 100}, {FieldId: 101}}
	require.NoError(t, store.Put(ctx, cfg))
	check(t, 0) // Previous load fields must not confirm the new configuration.
	version = store.GetConfigVersion(1)
	for _, r := range cfg.Replicas {
		for _, c := range channels {
			up(r.ReplicaID, c, version)
		}
	}
	check(t, 100)
	for _, action := range []string{"update", "identical_update", "source_update", "release", "release_reload"} {
		t.Run(action, func(t *testing.T) {
			require.NoError(t, store.Put(ctx, cfg))
			version := store.GetConfigVersion(1)
			for _, r := range cfg.Replicas {
				for _, c := range channels {
					up(r.ReplicaID, c, version)
				}
			}
			duringSnapshot = func() {
				if action == "release" || action == "release_reload" {
					store.StopPlanning(1)
					require.NoError(t, store.Remove(ctx, 1))
				}
				if action == "source_update" {
					cfg.AutoLoad = !cfg.AutoLoad
				}
				if action == "update" {
					cfg.LoadFields = append(cfg.LoadFields, &viewpb.LoadFieldConfig{FieldId: 200})
				}
				if action == "release_reload" {
					for _, r := range cfg.Replicas {
						r.ReplicaID += 100
					}
				}
				if action != "release" {
					require.NoError(t, store.Put(ctx, cfg))
				}
			}
			want := int64(0)
			if action == "identical_update" || action == "source_update" {
				want = 100
			}
			p := check(t, want)
			require.Equal(t, action == "release", p.Config == nil)
			if action == "source_update" {
				require.Equal(t, cfg.AutoLoad, p.Config.AutoLoad)
			}
			duringSnapshot = nil
			if action != "release" {
				if action == "identical_update" || action == "source_update" {
					require.Equal(t, version, store.GetConfigVersion(1))
					check(t, 100)
				} else {
					require.NotEqual(t, version, store.GetConfigVersion(1))
					check(t, 0)
				}
			}
		})
	}
	require.NoError(t, store.Put(ctx, cfg))
	channels = nil
	check(t, 0)
	cfg.Replicas = nil
	require.NoError(t, store.Put(ctx, cfg))
	channels = []string{"v0"}
	check(t, 0)
}

func TestLoadProgressPreservesFailureGeneration(t *testing.T) {
	store, err := loadmgr.RecoverLoadConfigStore(t.Context(), loadmgrtest.Dependencies(t))
	require.NoError(t, err)
	cfg := &loadmgr.LoadConfig{CollectionID: 1, Replicas: []*loadmgr.ReplicaAssignment{{ReplicaID: 10, ResourceGroup: "rg1"}}}
	require.NoError(t, store.Put(t.Context(), cfg))
	version := store.GetConfigVersion(1)
	failure := &coordview.ViewPreparationFailure{LoadInfoVersion: version, SchemaVersion: 2, Version: qviews.QueryViewVersion{DataVersion: qviews.DataVersion{StreamingVersion: 3}}, Err: merr.Wrap(merr.ErrSegcoreUnsupported, "backend unavailable")}
	stat := &coordview.ShardStats{PreparationFailure: failure}
	patch := mockey.Mock((*coordview.ShardViewRegistry).SnapshotForShards).To(func(_ *coordview.ShardViewRegistry, _ []qviews.ShardID) *coordview.ShardViewSnapshot {
		return coordview.NewShardViewSnapshot(1, map[qviews.ShardID]*coordview.ShardStats{{ReplicaID: 10, VChannel: "v0"}: stat})
	}).Build()
	defer patch.UnPatch()
	registry := &coordview.ShardViewRegistry{}
	channels := []string{"v0"}
	require.ErrorIs(t, Get(store, registry, 1, channels).Err, merr.ErrSegcoreUnsupported)
	require.NoError(t, GetInResourceGroup(store, registry, 1, channels, "rg2").Err)
	require.NoError(t, GetAtSchemaVersion(store, registry, 1, channels, 1).Err)
	require.ErrorIs(t, GetAtSchemaVersion(store, registry, 1, channels, 2).Err, merr.ErrSegcoreUnsupported)
	require.NoError(t, GetAtVersions(store, registry, 1, channels, 2, qviews.DataVersion{StreamingVersion: 4}).Err)
	stat.UpVersion = &qviews.QueryViewVersion{}
	stat.UpLoadInfoVersion = version
	require.NoError(t, Get(store, registry, 1, channels).Err, "serving generation wins over a later preparation failure")
	stat.UpVersion = nil
	failure.LoadInfoVersion++
	require.NoError(t, Get(store, registry, 1, channels).Err, "another configuration's failure must not leak")
}
