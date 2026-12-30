package loadstatus

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/views/coord/coordview"
	"github.com/milvus-io/milvus/internal/views/coord/loadmgr"
	"github.com/milvus-io/milvus/internal/views/coord/loadmgr/loadmgrtest"
	"github.com/milvus-io/milvus/internal/views/coord/readiness"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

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
	require.True(t, SplitReady(store, &coordview.ShardViewRegistry{}, 1, channels, qviews.DataVersion{}, true))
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
	ready := func(prewarm bool, dv qviews.DataVersion) bool {
		return SplitReady(store, &coordview.ShardViewRegistry{}, 1, channels, dv, prewarm)
	}
	require.True(t, ready(false, qviews.DataVersion{}))
	require.False(t, ready(true, qviews.DataVersion{}))
	for _, channel := range channels {
		stats[qviews.ShardID{ReplicaID: 10, VChannel: channel}].UpSplitPrewarm = true
	}
	require.True(t, ready(true, qviews.DataVersion{}))
	require.False(t, ready(false, qviews.DataVersion{}))
	require.False(t, ready(true, qviews.DataVersion{CompactVersion: 1}))
	// Standby split prewarm views must never count toward public serving readiness.
	require.Zero(t, Get(store, &coordview.ShardViewRegistry{}, 1, channels).Percentage())
	require.False(t, GetAtSchemaVersion(store, &coordview.ShardViewRegistry{}, 1, channels, 0).Ready())
	require.False(t, GetAtVersions(store, &coordview.ShardViewRegistry{}, 1, channels, 0, qviews.DataVersion{}).Ready())
	for _, channel := range channels {
		stats[qviews.ShardID{ReplicaID: 10, VChannel: channel}].UpSplitPrewarm = false
	}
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

func TestWaitExcludesStandbySplitPrewarm(t *testing.T) {
	ctx := t.Context()
	store, err := loadmgr.RecoverLoadConfigStore(ctx, loadmgrtest.Dependencies(t))
	require.NoError(t, err)
	require.NoError(t, store.Put(ctx, &loadmgr.LoadConfig{
		CollectionID: 1,
		Replicas:     []*loadmgr.ReplicaAssignment{{ReplicaID: 10}},
	}))
	version := store.GetConfigVersion(1)
	shardID := qviews.ShardID{ReplicaID: 10, VChannel: "v0"}
	stats := map[qviews.ShardID]*coordview.ShardStats{
		shardID: {
			UpVersion:         &qviews.QueryViewVersion{},
			UpLoadInfoVersion: version,
			UpSchemaVersion:   0,
			UpSplitPrewarm:    true,
		},
	}
	patch := mockey.Mock((*coordview.ShardViewRegistry).SnapshotForShards).To(func(_ *coordview.ShardViewRegistry, _ []qviews.ShardID) *coordview.ShardViewSnapshot {
		return coordview.NewShardViewSnapshot(1, stats)
	}).Build()
	defer patch.UnPatch()

	changes := readiness.NewNotifications()
	shortCtx, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, Wait(shortCtx, store, &coordview.ShardViewRegistry{}, changes, 1, []string{"v0"}, 0, qviews.DataVersion{}), context.DeadlineExceeded)

	stats[shardID].UpSplitPrewarm = false
	changes.Notify(1)
	require.NoError(t, Wait(ctx, store, &coordview.ShardViewRegistry{}, changes, 1, []string{"v0"}, 0, qviews.DataVersion{}))
	require.NoError(t, WaitAtSchema(ctx, store, &coordview.ShardViewRegistry{}, changes, 1, []string{"v0"}, 0))
}
