package resource

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	catalogkv "github.com/milvus-io/milvus/internal/metastore/kv/querycoord"
	"github.com/milvus-io/milvus/internal/views/coord/balancer"
	"github.com/milvus-io/milvus/internal/views/coord/balancer/api"
	"github.com/milvus-io/milvus/internal/views/coord/balancer/cache"
	"github.com/milvus-io/milvus/internal/views/coord/coordview"
	"github.com/milvus-io/milvus/internal/views/coord/loadmgr"
	"github.com/milvus-io/milvus/internal/views/coord/loadmgr/loadmgrtest"
	"github.com/milvus-io/milvus/internal/views/coord/readiness"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func managementResources(t *testing.T) *Resources {
	t.Helper()
	for _, patch := range []*mockey.Mocker{
		mockey.Mock(catalogkv.Catalog.GetCollections).Return([]*querypb.CollectionLoadInfo(nil), nil).Build(),
		mockey.Mock(catalogkv.Catalog.GetPartitions).Return(map[int64][]*querypb.PartitionLoadInfo(nil), nil).Build(),
		mockey.Mock(catalogkv.Catalog.GetReplicas).Return([]*querypb.Replica(nil), nil).Build(),
		mockey.Mock(catalogkv.Catalog.SaveCollection).Return(nil).Build(),
		mockey.Mock(catalogkv.Catalog.SaveReplica).Return(nil).Build(),
		mockey.Mock(catalogkv.Catalog.ReleaseCollection).Return(nil).Build(),
		mockey.Mock(catalogkv.Catalog.ReleaseReplicas).Return(nil).Build(),
	} {
		t.Cleanup(func() { patch.UnPatch() })
	}
	store, err := loadmgr.RecoverLoadConfigStore(t.Context(), loadmgrtest.Dependencies(t))
	require.NoError(t, err)
	r := &Resources{
		LoadConfigs: store, ShardViews: &coordview.ShardViewRegistry{}, Readiness: readiness.NewNotifications(),
		Balancer: &balancer.DefaultBalancer{}, BalanceCache: cache.New(nil),
		VChannels: func(context.Context, int64) ([]string, error) { return []string{"v0", "v1"}, nil },
	}
	store.RegisterObserver(func(id int64, released bool) {
		if released {
			r.Readiness.Release(id)
		} else {
			r.Readiness.Notify(id)
		}
	})
	t.Cleanup(r.Readiness.Close)
	require.NoError(t, store.Put(t.Context(), &loadmgr.LoadConfig{
		CollectionID: 1,
		Replicas: []*loadmgr.ReplicaAssignment{
			{ReplicaID: 10, ResourceGroup: "rg1"},
			{ReplicaID: 11, ResourceGroup: "rg1"},
		},
	}))
	return r
}

func TestQueryViewReplicas(t *testing.T) {
	r := managementResources(t)
	r.BalanceCache.PublishNode(2, &api.NodeInfo{NodeID: 2, Alive: true})
	r.BalanceCache.PublishNode(4, &api.NodeInfo{NodeID: 4, Alive: true, ResourceGroup: "rg2"})
	cfg, version := r.LoadConfigs.GetConfigWithVersion(1)
	pl := &balancer.CollectionPlacement{
		Config: cfg, ConfigVersion: version, Nodes: map[int64][]int64{10: {1, 2}, 11: {3}},
		Shards: map[qviews.ShardID]*coordview.ShardStats{
			{ReplicaID: 10, VChannel: "v0"}: {UpVersion: &qviews.QueryViewVersion{}, UpNodes: []int64{2, 4}},
			{ReplicaID: 11, VChannel: "v0"}: {PreparingVersion: &qviews.QueryViewVersion{}, PreparingNodes: []int64{3}},
		},
	}
	patch := mockey.Mock((*balancer.DefaultBalancer).Placement).Return(pl, nil).Build()
	defer patch.UnPatch()
	replicas, err := r.Replicas(t.Context(), 1, true)
	require.NoError(t, err)
	require.Len(t, replicas, 2)
	require.Equal(t, []int64{1, 2, 4}, replicas[0].NodeIds)
	require.Equal(t, map[string]int32{"rg2": 1}, replicas[0].NumOutboundNode)
	require.Len(t, replicas[0].ShardReplicas, 1)
	require.Equal(t, []int64{2, 4}, replicas[0].ShardReplicas[0].NodeIds)
	require.Empty(t, replicas[1].ShardReplicas, "desired replica must not fabricate serving shards")
	replicas, err = r.Replicas(t.Context(), 1, false)
	require.NoError(t, err)
	require.Empty(t, replicas[0].ShardReplicas[0].NodeIds)
	// Release/reload creates a new version and lifecycle even for identical content.
	r.VChannels = func(ctx context.Context, _ int64) ([]string, error) {
		r.LoadConfigs.StopPlanning(1)
		require.NoError(t, r.LoadConfigs.Remove(ctx, 1))
		require.NoError(t, r.LoadConfigs.Put(ctx, cfg))
		return []string{"v0", "v1"}, nil
	}
	_, err = r.Replicas(t.Context(), 1, true)
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
}

func TestManualBalanceAcceptanceConfigFence(t *testing.T) {
	r := managementResources(t)
	cfg := r.LoadConfigs.GetConfig(1)
	started, released := make(chan struct{}), make(chan error, 1)
	require.NoError(t, r.LoadConfigs.WithCurrentConfig(cfg, func() error {
		go func() {
			close(started)
			r.LoadConfigs.StopPlanning(1)
			released <- r.LoadConfigs.Remove(t.Context(), 1)
		}()
		<-started
		select {
		case <-released:
			t.Fatal("release passed the acceptance fence")
		default:
		}
		require.Same(t, cfg, r.LoadConfigs.GetConfig(1))
		return nil
	}))
	select {
	case err := <-released:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("acceptance retained the config lock")
	}
	require.NoError(t, r.LoadConfigs.Put(t.Context(), cfg))
	err := r.LoadConfigs.WithCurrentConfig(cfg, func() error {
		t.Fatal("old request was accepted after release/reload")
		return nil
	})
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
}
