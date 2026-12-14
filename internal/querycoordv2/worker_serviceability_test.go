package querycoordv2

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	qnmanager "github.com/milvus-io/milvus/internal/querynodev2/client/manager"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/internal/views/coord/balancer/api"
	"github.com/milvus-io/milvus/internal/views/coord/balancer/cache"
	"github.com/milvus-io/milvus/internal/views/coord/loadmgr"
	"github.com/milvus-io/milvus/internal/views/coord/loadmgr/loadmgrtest"
	"github.com/milvus-io/milvus/internal/views/coord/loadstatus"
	"github.com/milvus-io/milvus/internal/views/coord/resource"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func workerView(replica int64, channel string, schema int32, version int64, nodes ...int64) *viewpb.QueryViewOfShard {
	v := testPersistedQueryView(1, qviews.ShardID{ReplicaID: replica, VChannel: channel})
	v.Meta.SchemaVersion = schema
	v.Meta.Version.QueryVersion = version
	v.StreamingNode = &viewpb.QueryViewOfStreamingNode{}
	for i, node := range nodes {
		v.QueryNode = append(v.QueryNode, &viewpb.QueryViewOfQueryNode{NodeId: node, Partitions: []*viewpb.QueryViewOfPartition{{
			PartitionId: 1, SegmentIds: []int64{101 + int64(i)}, SegmentManifestVersions: []int64{7},
		}}})
	}
	return v
}

func TestWorkerReplicaServiceability(t *testing.T) {
	ctx := t.Context()
	const a, b = "p_1v0", "q_1v1"
	channels := []string{a, b}
	store, err := loadmgr.RecoverLoadConfigStore(ctx, loadmgrtest.Dependencies(t))
	require.NoError(t, err)
	cfg := &loadmgr.LoadConfig{
		CollectionID: 1, PartitionIDs: []int64{1},
		Replicas: []*loadmgr.ReplicaAssignment{{ReplicaID: 11, ResourceGroup: "g"}, {ReplicaID: 12, ResourceGroup: "h"}},
	}
	require.NoError(t, store.Put(ctx, cfg))

	// One schema handoff, one unrelated preparation and a pure SN replica.
	preparing := workerView(11, b, 0, 2, 40)
	preparing.Meta.State = viewpb.QueryViewState_QueryViewStatePreparing
	views, _ := newReadinessTestServerWithStore(t, store,
		workerView(11, a, 0, 1, 10, 20), workerView(11, a, 1, 2, 30),
		workerView(11, b, 0, 1, 20), preparing, workerView(12, a, 0, 1), workerView(12, b, 0, 1))
	first := createTestSession(10, "first", false)
	second := createTestSession(20, "second", false)
	s := newWorkerTestServer(t, nil, first, second)
	r := s.qviewsRuntime
	r.loadConfigStore = store
	r.shardViewRegistry = views.qviewsRuntime.shardViewRegistry
	r.readyChanges = views.qviewsRuntime.readyChanges
	r.resources = &resource.Resources{VChannels: func(context.Context, int64) ([]string, error) { return channels, nil }}
	t.Cleanup(r.shardViewRegistry.RegisterPublicationListener(s.cache.PublishShard))
	check := func() map[int64]error { return s.CheckReplicasServiceable(ctx, 1) }
	assert.Len(t, check(), 2, "neither generation is known to be public during recovery")
	r.shardViewRegistry.PublishCollectionSchema(1, 0)
	assert.ErrorIs(t, check()[11], merr.ErrServiceNotReady, "resolver replay cannot certify a session")
	assert.NoError(t, check()[12], "pure SN has no Worker dependency")

	s.listTestNodes(map[string]*sessionutil.Session{"first": first, "second": second})
	require.Empty(t, check(), "unpublished Up and Preparing do not serve public reads")
	s.suspend(t, 10)
	s.applyTestEvent(&sessionutil.SessionEvent{EventType: sessionutil.SessionUpdateEvent, Session: createTestSession(20, second.Address, true)})
	require.Empty(t, check(), "reachable paused and stopping Workers still serve the old Up")
	var dirty []int64
	s.cache.SetScheduler(func(scope api.TriggerScope) { dirty = append(dirty, scope.DirtyNodes...) })
	s.onNode(10, nil)
	assert.ErrorIs(t, check()[11], merr.ErrServiceNotReady, "routing is unknown")
	require.Equal(t, []int64{10}, dirty, "route loss wakes the scheduler without a new View")
	s.onNode(10, &qnmanager.NodeInfo{ServerID: 10, Address: first.Address})
	require.Equal(t, []int64{10, 10}, dirty)
	s.cache.SetScheduler(nil)
	require.Empty(t, check())
	s.applyTestEvent(&sessionutil.SessionEvent{EventType: sessionutil.SessionDelEvent, Session: first})
	failed := check()
	assert.Len(t, failed, 1)
	assert.ErrorIs(t, failed[11], merr.ErrServiceNotReady, "a missing Worker on only the first channel blocks that replica")
	assert.ErrorContains(t, failed[11], a)
	assert.ErrorContains(t, failed[11], "worker 10")
	assert.NoError(t, failed[12])
	assert.EqualValues(t, 100, loadstatus.Get(store, r.shardViewRegistry, 1, channels).Percentage())
	require.ElementsMatch(t, []int64{10, 20, 30, 40}, s.GetInternalReplicasByCollection(ctx, 1)[0].GetNodes())
	s.applyTestEvent(&sessionutil.SessionEvent{EventType: sessionutil.SessionAddEvent, Session: first})
	require.Empty(t, check())
	s.applyTestEvent(&sessionutil.SessionEvent{EventType: sessionutil.SessionAddEvent, Session: createTestSession(50, second.Address, false)})
	assert.ErrorIs(t, check()[11], merr.ErrServiceNotReady, "a replacement cannot serve its predecessor's view")
	require.Len(t, check(), 1)
}

func TestWorkerServiceabilityEmptyPlacementAndMetadata(t *testing.T) {
	ctx := t.Context()
	const channel = "p_1v0"
	store, err := loadmgr.RecoverLoadConfigStore(ctx, loadmgrtest.Dependencies(t))
	require.NoError(t, err)
	cfg := &loadmgr.LoadConfig{
		CollectionID: 1, PartitionIDs: []int64{1},
		Replicas: []*loadmgr.ReplicaAssignment{{ReplicaID: 11}},
	}
	require.NoError(t, store.Put(ctx, cfg))
	view := workerView(11, channel, 0, 1)
	// The query plan skips workers with no sealed segments. The manager
	// must still retain their full footprint until teardown.
	view.QueryNode = []*viewpb.QueryViewOfQueryNode{
		{NodeId: 10}, {NodeId: 20, Partitions: []*viewpb.QueryViewOfPartition{{PartitionId: 1}}},
	}
	s, _ := newReadinessTestServerWithStore(t, store, view)
	r := s.qviewsRuntime
	r.shardViewRegistry.PublishCollectionSchema(1, 0)
	r.balanceCache = cache.New(nil)
	defer r.balanceCache.Close()
	r.resources = &resource.Resources{VChannels: func(context.Context, int64) ([]string, error) { return []string{channel}, nil }}
	check := func() error { return s.CheckReplicasServiceable(ctx, 1)[11] }
	assert.NoError(t, check())
	require.Empty(t, s.CheckReplicasServiceable(ctx, 2))
	stats := r.shardViewRegistry.Get(qviews.ShardID{ReplicaID: 11, VChannel: channel}).Stats()
	require.Equal(t, []int64{10, 20}, stats.UpNodes)
	require.Equal(t, stats.UpNodes, stats.ResidentNodes)
	r.resources.VChannels = func(context.Context, int64) ([]string, error) { return nil, nil }
	require.ErrorIs(t, check(), merr.ErrServiceNotReady)
	r.resources.VChannels = func(context.Context, int64) ([]string, error) { return nil, context.DeadlineExceeded }
	require.ErrorIs(t, check(), context.DeadlineExceeded)
	r.resources.VChannels = func(context.Context, int64) ([]string, error) {
		next := cfg.Clone()
		next.PartitionIDs = []int64{1, 2}
		require.NoError(t, store.Put(ctx, next))
		return []string{channel}, nil
	}
	require.ErrorContains(t, check(), "load config changed")
}

func TestWorkerVisibleSchemaChanges(t *testing.T) {
	ctx := t.Context()
	const channel = "p_1v0"
	store, err := loadmgr.RecoverLoadConfigStore(ctx, loadmgrtest.Dependencies(t))
	require.NoError(t, err)
	require.NoError(t, store.Put(ctx, &loadmgr.LoadConfig{
		CollectionID: 1, PartitionIDs: []int64{1},
		Replicas: []*loadmgr.ReplicaAssignment{{ReplicaID: 11}},
	}))
	views, _ := newReadinessTestServerWithStore(t, store, workerView(11, channel, 0, 1, 10), workerView(11, channel, 1, 2, 20))
	node := createTestSession(20, "new", false)
	s := newWorkerTestServer(t, nil, node)
	s.listTestNodes(map[string]*sessionutil.Session{"new": node})
	r := s.qviewsRuntime
	r.loadConfigStore = store
	r.shardViewRegistry = views.qviewsRuntime.shardViewRegistry
	r.readyChanges = views.qviewsRuntime.readyChanges
	r.resources = &resource.Resources{VChannels: func(context.Context, int64) ([]string, error) { return []string{channel}, nil }}
	r.shardViewRegistry.PublishCollectionSchema(1, 0)
	assert.ErrorIs(t, s.CheckReplicasServiceable(ctx, 1)[11], merr.ErrServiceNotReady, "target Up cannot mask unavailable published schema")
	r.shardViewRegistry.PublishCollectionSchema(1, 1)
	require.Empty(t, s.CheckReplicasServiceable(ctx, 1))
	require.ElementsMatch(t, []int64{10, 20}, s.GetInternalReplicasByCollection(ctx, 1)[0].GetNodes(), "old references persist through Down")
}
