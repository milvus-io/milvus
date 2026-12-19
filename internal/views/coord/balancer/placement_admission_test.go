package balancer

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/views/coord/balancer/cache"
	"github.com/milvus-io/milvus/internal/views/coord/coordview/syncer"
	"github.com/milvus-io/milvus/internal/views/coord/loadmgr"
	"github.com/milvus-io/milvus/internal/views/coord/loadmgr/loadmgrtest"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func acknowledgePlacement(_ context.Context, group syncer.SyncGroup) error {
	for _, views := range group.ViewsByNode {
		for _, view := range views {
			response := view.View.IntoProto()
			if view.View.State() == qviews.QueryViewStatePreparing {
				response.Meta.State = viewpb.QueryViewState_QueryViewStateReady
			}
			view.OnSyncResponse(qviews.NewQueryViewAtWorkNodeFromProto(response))
		}
	}
	return nil
}

// Interpose only at the return from the real reference providers. Both pins
// and the manager's cleanup on rejection go through their production paths.
func waitForPlacementRefs(t *testing.T, refs dataview.Manager, onData, onLoad func()) func() {
	t.Helper()
	probe, err := refs.Get(t.Context(), 1, &viewpb.DataVersion{StreamingVersion: 1})
	require.NoError(t, err)
	require.NotNil(t, probe)
	probe.Deref()
	deref := mockey.Mock(mockey.GetMethod(probe, "Deref")).Build()
	t.Cleanup(func() { deref.UnPatch() })
	var get func(context.Context, int64, *viewpb.DataVersion) (qviews.DataViewRef, error)
	data := mockey.Mock(mockey.GetMethod(refs, "Get")).Origin(&get).To(func(ctx context.Context, id int64, version *viewpb.DataVersion) (qviews.DataViewRef, error) {
		ref, err := get(ctx, id, version)
		if onData != nil {
			onData()
		}
		return ref, err
	}).Build()
	t.Cleanup(func() { data.UnPatch() })
	var released atomic.Int32
	var acquire func(*loadmgr.LoadConfigStore, context.Context, int64, uint64) (func(), error)
	load := mockey.Mock((*loadmgr.LoadConfigStore).AcquireLoadInfo).Origin(&acquire).To(func(s *loadmgr.LoadConfigStore, ctx context.Context, id int64, version uint64) (func(), error) {
		release, err := acquire(s, ctx, id, version)
		if err != nil {
			return nil, err
		}
		if onLoad != nil {
			onLoad()
		}
		return func() {
			release()
			released.Add(1)
		}, nil
	}).Build()
	t.Cleanup(func() { load.UnPatch() })
	return func() {
		require.Equal(t, 1, data.Times())
		require.Equal(t, 1, load.Times())
		require.Equal(t, 1, deref.Times())
		require.EqualValues(t, 1, released.Load())
	}
}

func TestPlacementAdmissionAcrossReferenceWait(t *testing.T) {
	for _, tc := range []struct {
		path, change string
		duringLoad   bool
	}{
		{"automatic", "leave", false},
		{"manual", "move", true},
		{"compatibility", "stopping", false},
		{"published", "unroutable", true},
		{"manual", "suspend-resume", false},
		{"automatic", "reload", true},
		{"published", "load-changed", false},
		{"manual", "owner-changed", true},
		{"preparing", "new-instance", true},
		{"manual", "evacuate", true},
		{"automatic", "accounting", false},
	} {
		t.Run(tc.path+"/"+tc.change, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			store, err := loadmgr.RecoverLoadConfigStore(ctx, loadmgrtest.Dependencies(t))
			require.NoError(t, err)
			require.NoError(t, store.Put(ctx, cfgFor(1, 10, []int64{1}, nil)))
			cfg := store.GetConfig(1)
			syncViews := acknowledgePlacement
			if tc.path == "preparing" {
				syncViews = func(context.Context, syncer.SyncGroup) error { return nil }
			}
			registry, refs := registryWithRefs(t, store, syncViews)
			c := newTestCache(cfg)
			t.Cleanup(c.Close)
			id := cacheShard(1, 10)
			data := cacheData(1, id.VChannel, 10, 20, 30)
			c.PublishDataView(1, data)
			target := &NodeInfo{NodeID: 2, Alive: true, ResourceGroup: "rg1"}
			c.PublishNode(2, target)
			t.Cleanup(registry.RegisterPublicationListener(c.PublishShard))
			c.MarkReady()
			var schema int32
			var old *qviews.QueryViewVersion
			if tc.path != "automatic" {
				c.PublishNode(1, &NodeInfo{NodeID: 1, Alive: true, ResourceGroup: "rg1"})
				manager := registry.Ensure(id)
				// Moving 1000 increases the load on a node already serving 1002.
				// The source keeps 1001, so the set of workers stays identical.
				builder := qviews.NewQueryViewAtCoordBuilder(10, syntheticDataView(data, data.Shard(id.VChannel)), id.VChannel).
					SetAssignments(map[int64]map[int64][]int64{1: {1: {1000, 1001}}, 2: {1: {1002}}}).SetLoadInfoVersion(1)
				require.NoError(t, manager.AddPreparing(ctx, builder))
				if tc.path != "preparing" {
					require.Eventually(t, func() bool { return manager.Stats().UpVersion != nil }, 5*time.Second, time.Millisecond)
				}
				old = manager.Stats().UpVersion
				if tc.path == "published" {
					manager.PublishSchema(0)
					schema = 1
					c.PublishNode(1, nil)
				}
			}
			b := NewDefaultBalancer(c, registry, nil, func(context.Context, int64) (int32, error) { return schema, nil })
			b.policy.Plan(c, []qviews.ShardID{id})
			entered, proceed := make(chan struct{}), make(chan struct{})
			wait := func() {
				close(entered)
				select {
				case <-proceed:
				case <-ctx.Done():
				}
			}
			var onData, onLoad func()
			if tc.duringLoad {
				onLoad = wait
			} else {
				onData = wait
			}
			checkReleased := waitForPlacementRefs(t, refs, onData, onLoad)
			done := make(chan error, 1)
			var workers sync.WaitGroup
			workers.Go(func() {
				var err error
				switch tc.path {
				case "manual", "preparing":
					_, err = b.MoveSegmentsAndWait(ctx, 1, 1, []int64{2}, []int64{1000})
				case "compatibility":
					_, err = b.MoveSegments(ctx, cfg, 1, []int64{2}, []int64{1000})
				default:
					b.Trigger(TriggerScope{DirtyShards: []qviews.ShardID{id}})
					err = b.Reconcile(ctx)
				}
				done <- err
			})
			defer func() {
				cancel()
				workers.Wait()
			}()
			select {
			case <-entered:
			case err := <-done:
				t.Fatalf("admission returned before acquiring refs: %v", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			// The shard lock must not span either I/O wait.
			require.Equal(t, old, registry.Get(id).Stats().UpVersion)
			switch tc.change {
			case "leave", "suspend-resume":
				c.PublishNode(2, &NodeInfo{NodeID: 2, Alive: true})
				if tc.change == "suspend-resume" {
					c.PublishNode(2, target)
				}
			case "move":
				c.PublishNode(2, &NodeInfo{NodeID: 2, Alive: true, ResourceGroup: "rg2"})
			case "stopping":
				c.PublishNode(2, &NodeInfo{NodeID: 2, Alive: true, Stopping: true, ResourceGroup: "rg1"})
			case "unroutable":
				c.PublishNode(2, nil)
			case "reload":
				c.PublishLoadConfig(1, nil, 2)
				c.PublishLoadConfig(1, cfg, 1)
			case "load-changed":
				c.PublishLoadConfig(1, cfg.Clone(), 2)
			case "owner-changed":
				c.GetCollection(1).Planning().StoreLayout("rg1", &cache.ReplicaLayout{
					Replicas: []int64{10, 11}, Nodes: []int64{1, 2},
					Targets: map[int64][]int64{10: {1}, 11: {2}}, Owners: map[int64]int64{1: 10, 2: 11},
				})
			case "new-instance":
				c.PublishNode(2, &NodeInfo{NodeID: 2, Alive: true, ResourceGroup: "rg1", Generation: 42})
			case "evacuate":
				c.PublishNode(1, &NodeInfo{NodeID: 1, Alive: true, Stopping: true})
			case "accounting":
				before := c.GetNode(2)
				publishBackgroundRows(c, map[int64]int64{2: 77})
				require.NotSame(t, before, c.GetNode(2))
				c.PublishNode(3, &NodeInfo{NodeID: 3, Alive: true, ResourceGroup: "rg1"})
			}
			close(proceed)
			if tc.change == "accounting" || tc.change == "evacuate" {
				require.NoError(t, <-done)
				require.Eventually(t, func() bool {
					stats := registry.Get(id).Stats()
					return stats.UpVersion != nil && stats.UpPlacement.Assignments[1000] == 2
				}, 5*time.Second, time.Millisecond)
				if tc.change == "evacuate" {
					require.EqualValues(t, 1, registry.Get(id).Stats().UpPlacement.Assignments[1001])
				}
				return
			}
			err = <-done
			require.ErrorIs(t, err, merr.ErrServiceUnavailable)
			require.True(t, merr.IsRetryableErr(err))
			checkReleased()
			if tc.path == "automatic" || tc.path == "published" {
				require.Contains(t, b.ready.items, id)
			}
			if tc.path == "preparing" {
				stats := registry.Get(id).Stats()
				require.Equal(t, ver(1, 0, 1), stats.PreparingVersion)
				require.EqualValues(t, 1, stats.PreparingPlacement.Assignments[1000])
				return
			}
			if old == nil {
				require.Nil(t, registry.Get(id))
				return
			}
			stats := registry.Get(id).Stats()
			require.Equal(t, old, stats.UpVersion)
			require.Nil(t, stats.PreparingVersion)
			require.EqualValues(t, 1, stats.UpPlacement.Assignments[1000])
		})
	}
}

func TestAutomaticAdmissionAfterLayout(t *testing.T) {
	cfg := cfgFor(1, 10, []int64{1}, nil)
	cfg.Replicas = append(cfg.Replicas, &loadmgr.ReplicaAssignment{ReplicaID: 11, ResourceGroup: "rg2"})
	c := newTestCache(cfg)
	t.Cleanup(c.Close)
	first, other := cacheShard(1, 10), cacheShard(1, 11)
	sn := qviews.ShardID{ReplicaID: 10, VChannel: "by-dev-rootcoord-dml_0_1v1"}
	ids := []qviews.ShardID{first, other, sn}
	publishTestData(c, 1, qviews.DataVersion{StreamingVersion: 1},
		map[int64]*SegmentDataView{1000: {SegmentID: 1000, PartitionID: 1, LogicalSize: 10}},
		shardDataView(first.VChannel, 1, 1000), shardDataView(sn.VChannel, 1))
	worker := &NodeInfo{NodeID: 1, Alive: true, ResourceGroup: "rg1"}
	publishTestNodes(c, worker, &NodeInfo{NodeID: 2, Alive: true, ResourceGroup: "rg2"})
	c.MarkReady()
	registry := emptyRegistry(t)
	t.Cleanup(registry.RegisterPublicationListener(c.PublishShard))
	b := NewDefaultBalancer(c, registry, nil, nil)
	c.SetNotifier(nil) // Only rejection can requeue the shard.
	p := newPlanningContext(c)
	p.boundedBatch = true
	plan := b.policy.Plan(p, ids)
	require.Len(t, plan.Prepares, 3)
	require.Contains(t, plan.Prepares[first].Assignments(), int64(1))
	require.Empty(t, plan.Prepares[sn].Assignments())
	c.PublishNode(1, &NodeInfo{NodeID: 1, Alive: true, ResourceGroup: "rg2"})
	require.NoError(t, b.apply(t.Context(), p, plan, ids))
	require.Nil(t, registry.Get(first))
	require.Contains(t, b.ready.items, first)
	require.NotContains(t, b.ready.items, other)
	require.Equal(t, []int64{2}, registry.Get(other).Stats().PreparingNodes)
	require.NotNil(t, registry.Get(sn).Stats().PreparingVersion)
	require.Empty(t, registry.Get(sn).Stats().PreparingNodes)

	// No new notification or periodic scan. Retry against a fresh layout.
	c.PublishNode(1, worker)
	require.NoError(t, b.Reconcile(t.Context()))
	stats := registry.Get(first).Stats()
	require.Equal(t, []int64{1}, stats.PreparingNodes)
	require.Equal(t, ver(1, 0, 1), stats.PreparingVersion)
}

func TestPublishedAdmissionAfterLayout(t *testing.T) {
	c := newTestCache(cfgFor(1, 10, []int64{1}, nil))
	t.Cleanup(c.Close)
	id := cacheShard(1, 10)
	data := cacheData(1, id.VChannel, 10)
	c.PublishDataView(1, data)
	target := &NodeInfo{NodeID: 2, Alive: true, ResourceGroup: "rg1"}
	c.PublishNode(2, target)
	c.MarkReady()
	registry := emptyRegistry(t, acknowledgePlacement)
	t.Cleanup(registry.RegisterPublicationListener(c.PublishShard))
	manager := registry.Ensure(id)
	source := qviews.NewQueryViewAtCoordBuilder(10, syntheticDataView(data, data.Shard(id.VChannel)), id.VChannel).
		SetAssignments(map[int64]map[int64][]int64{1: {1: {1000}}}).SetLoadInfoVersion(1)
	require.NoError(t, manager.AddPreparing(t.Context(), source))
	require.Eventually(t, func() bool { return manager.Stats().UpVersion != nil }, 5*time.Second, time.Millisecond)
	manager.PublishSchema(0)
	c.PublishLoadConfig(1, cfgFor(1, 10, []int64{1}, []int64{100}), 2)
	b := NewDefaultBalancer(c, registry, nil, func(context.Context, int64) (int32, error) { return 1, nil })
	c.SetNotifier(nil)
	p := newPlanningContext(c)
	ids, err := b.readSchemaVersions(t.Context(), p, []qviews.ShardID{id})
	require.NoError(t, err)
	require.Empty(t, b.policy.Plan(p, ids).Prepares)
	c.PublishNode(2, &NodeInfo{NodeID: 2, Alive: true})
	require.NoError(t, b.recoverPublishedSchemas(t.Context(), p, ids))
	require.Contains(t, b.ready.items, id)
	require.Nil(t, manager.Stats().PreparingVersion)
	require.Equal(t, ver(1, 0, 1), manager.Stats().UpVersion)
	c.PublishNode(2, target)
	require.NoError(t, b.Reconcile(t.Context()))
	require.Eventually(t, func() bool {
		return manager.Stats().UpPlacement.Assignments[1000] == 2
	}, 5*time.Second, time.Millisecond)
	stats := manager.Stats()
	require.Equal(t, ver(1, 0, 2), stats.UpVersion)
	require.EqualValues(t, 1, stats.UpLoadInfoVersion)
	require.Zero(t, stats.UpSchemaVersion)
}

func TestManualAdmissionAfterLayout(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cfg := cfgFor(1, 10, []int64{1}, nil)
	c := newTestCache(cfg)
	t.Cleanup(c.Close)
	ids := []qviews.ShardID{cacheShard(1, 10), {ReplicaID: 10, VChannel: "by-dev-rootcoord-dml_0_1v1"}}
	publishTestData(c, 1, qviews.DataVersion{StreamingVersion: 1}, nil,
		shardDataView(ids[0].VChannel, 1, 1000), shardDataView(ids[1].VChannel, 1, 1001))
	target := &NodeInfo{NodeID: 2, Alive: true, ResourceGroup: "rg1"}
	publishTestNodes(c, &NodeInfo{NodeID: 1, Alive: true, ResourceGroup: "rg1"}, target)
	c.MarkReady()
	registry, refs := registryWithRefs(t, nil, acknowledgePlacement)
	t.Cleanup(registry.RegisterPublicationListener(c.PublishShard))
	data := c.GetCollection(1).DataView()
	for i, id := range ids {
		mgr := registry.Ensure(id)
		builder := qviews.NewQueryViewAtCoordBuilder(10, syntheticDataView(data, data.Shard(id.VChannel)), id.VChannel).
			SetAssignments(map[int64]map[int64][]int64{1: {1: {1000 + int64(i)}}}).SetLoadInfoVersion(1)
		require.NoError(t, mgr.AddPreparing(ctx, builder))
		require.Eventually(t, func() bool { return mgr.Stats().UpVersion != nil }, 5*time.Second, time.Millisecond)
	}
	b := NewDefaultBalancer(c, registry, nil, nil)
	b.policy.Plan(c, ids)
	var placement func(*DefaultBalancer, *planningContext, int64) (*CollectionPlacement, error)
	patch := mockey.Mock((*DefaultBalancer).placementLocked).Origin(&placement).To(func(b *DefaultBalancer, p *planningContext, collection int64) (*CollectionPlacement, error) {
		pl, err := placement(b, p, collection)
		require.True(t, pl.LayoutReady)
		require.Contains(t, pl.Nodes[10], int64(2))
		c.PublishNode(2, &NodeInfo{NodeID: 2, Alive: true, ResourceGroup: "rg2"})
		return pl, err
	}).Build()
	defer patch.UnPatch()
	// Explicit and automatic destinations must both honor the new binding.
	for _, destinations := range [][]int64{{2}, nil} {
		c.PublishNode(2, target)
		_, err := b.MoveSegmentsAndWait(ctx, 1, 1, destinations, nil)
		require.ErrorIs(t, err, merr.ErrServiceUnavailable)
		c.PublishNode(2, target)
		_, err = b.MoveSegments(ctx, cfg, 1, destinations, nil)
		require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	}
	patch.UnPatch()
	c.PublishNode(2, target)
	_, err := b.ManualPlace(ctx, PlacementScope{CollectionID: 1}, func(builders map[qviews.ShardID]*qviews.QueryViewAtCoordBuilder) error {
		builders[ids[0]].SetAssignments(map[int64]map[int64][]int64{2: {1: {1000}}})
		c.PublishNode(2, &NodeInfo{NodeID: 2, Alive: true})
		c.PublishNode(2, target)
		return nil
	})
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	for _, id := range ids {
		require.Equal(t, ver(1, 0, 1), registry.Get(id).Stats().UpVersion)
		require.Nil(t, registry.Get(id).Stats().PreparingVersion)
	}

	// Both shards chose the same worker. Withdraw it only when the second
	// enters Get. The first exact completion is still observable.
	gets := 0
	waitForPlacementRefs(t, refs, func() {
		gets++
		if gets == 2 {
			c.PublishNode(2, &NodeInfo{NodeID: 2, Alive: true})
		}
	}, nil)
	results, err := b.MoveSegmentsAndWait(ctx, 1, 1, nil, nil)
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	require.Equal(t, 2, gets)
	require.Len(t, results, 2)
	first, second := results[ids[0]], results[ids[1]]
	require.True(t, first.Changed)
	require.NoError(t, first.Err)
	require.Equal(t, qviews.QueryViewStateUp, first.State)
	require.Equal(t, *ver(1, 0, 2), first.Version)
	require.False(t, second.Changed)
	require.ErrorIs(t, second.Err, merr.ErrServiceUnavailable)
	require.True(t, merr.IsRetryableErr(second.Err))
	require.Equal(t, []int64{2}, registry.Get(ids[0]).Stats().UpNodes)
	require.Equal(t, []int64{1}, registry.Get(ids[1]).Stats().UpNodes)
	require.Nil(t, registry.Get(ids[1]).Stats().PreparingVersion)
}
