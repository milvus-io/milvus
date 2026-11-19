package balancer_test

import (
	"context"
	"encoding/json"
	"fmt"
	"path"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"

	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	catalogkv "github.com/milvus-io/milvus/internal/metastore/kv/streamingcoord"
	"github.com/milvus-io/milvus/internal/mocks/mock_metastore"
	"github.com/milvus-io/milvus/internal/mocks/streamingnode/client/mock_manager"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/channel"
	_ "github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/policy"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/resource"
	coretypes "github.com/milvus-io/milvus/internal/types"
	kvfactory "github.com/milvus-io/milvus/internal/util/dependency/kv"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestBalancerFreezeNodeInOtherResourceGroup(t *testing.T) {
	// Regression test for #53176: a frozen node that is still in the session
	// (GetAllStreamingNodes) but invisible to CollectAllStatus (because it
	// belongs to a non-primary resource group) must NOT be silently unfrozen
	// during the freeze cleanup in fetchStreamingNodeStatus.
	setupBalancerConfigSource(t)
	oldRootPath := paramtable.Get().EtcdCfg.RootPath.SwapTempValue(fmt.Sprintf("freeze-other-rg-%d", time.Now().UnixNano()))
	oldMetaSubPath := paramtable.Get().EtcdCfg.MetaSubPath.SwapTempValue("meta")
	oldExpectedStreamingNodeNum := paramtable.Get().StreamingCfg.WALBalancerExpectedInitialStreamingNodeNum.SwapTempValue("0")
	defer paramtable.Get().EtcdCfg.RootPath.SwapTempValue(oldRootPath)
	defer paramtable.Get().EtcdCfg.MetaSubPath.SwapTempValue(oldMetaSubPath)
	defer paramtable.Get().StreamingCfg.WALBalancerExpectedInitialStreamingNodeNum.SwapTempValue(oldExpectedStreamingNodeNum)
	etcdClient, _ := kvfactory.GetEtcdAndPath()
	channel.ResetStaticPChannelStatsManager()
	channel.RecoverPChannelStatsManager([]string{})

	// Signal every balance round through this channel so the test can wait
	// deterministically for the round that runs the freeze cleanup.
	collected := make(chan struct{}, 64)
	// session view: node 3 is alive but belongs to another resource group.
	// Guarded by a mutex: the balancer goroutine reads it via the mock
	// closure while the test mutates it to simulate node 3 leaving the session.
	var allNodesMu sync.RWMutex
	allNodes := map[int64]*types.StreamingNodeInfoWithResourceGroup{
		1: {StreamingNodeInfo: types.StreamingNodeInfo{ServerID: 1, Address: "localhost:1"}, ResourceGroup: "rg-primary"},
		2: {StreamingNodeInfo: types.StreamingNodeInfo{ServerID: 2, Address: "localhost:2"}, ResourceGroup: "rg-primary"},
		3: {StreamingNodeInfo: types.StreamingNodeInfo{ServerID: 3, Address: "localhost:3"}, ResourceGroup: "rg-other"},
	}
	streamingNodeManager := mock_manager.NewMockManagerClient(t)
	streamingNodeManager.EXPECT().WatchNodeChanged(mock.Anything).Return(make(chan struct{}), nil)
	streamingNodeManager.EXPECT().Assign(mock.Anything, mock.Anything).Return(nil).Maybe()
	streamingNodeManager.EXPECT().Remove(mock.Anything, mock.Anything).Return(nil).Maybe()
	// No .Maybe(): the freeze cleanup MUST call GetAllStreamingNodes every round,
	// otherwise this test would silently pass on the buggy RG-filtered cleanup.
	streamingNodeManager.EXPECT().GetAllStreamingNodes(mock.Anything).RunAndReturn(func(ctx context.Context) (map[int64]*types.StreamingNodeInfoWithResourceGroup, error) {
		allNodesMu.RLock()
		defer allNodesMu.RUnlock()
		result := make(map[int64]*types.StreamingNodeInfoWithResourceGroup, len(allNodes))
		for id, node := range allNodes {
			result[id] = node
		}
		return result, nil
	})
	streamingNodeManager.EXPECT().CollectAllStatus(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, rgName string) (map[int64]*types.StreamingNodeStatus, error) {
		select {
		case collected <- struct{}{}:
		default:
		}
		// node 3 is NOT in the primary resource group status view.
		return map[int64]*types.StreamingNodeStatus{
			1: {StreamingNodeInfo: types.StreamingNodeInfo{ServerID: 1, Address: "localhost:1"}},
			2: {StreamingNodeInfo: types.StreamingNodeInfo{ServerID: 2, Address: "localhost:2"}},
		}, nil
	})

	catalog := mock_metastore.NewMockStreamingCoordCataLog(t)
	s := sessionutil.NewMockSession(t)
	s.EXPECT().GetRegisteredRevision().Return(int64(1))
	resource.InitForTest(
		resource.OptETCD(etcdClient),
		resource.OptStreamingCatalog(catalog),
		resource.OptStreamingManagerClient(streamingNodeManager),
		resource.OptSession(&balanceTestSession{SessionInterface: s}),
		resource.OptTopologyCatalog(catalogkv.NewReplicaTopologyCatalog(etcdkv.NewEtcdKV(etcdClient, paramtable.Get().EtcdCfg.MetaRootPath.GetValue()))),
		resource.OptMixCoordClient(syncutil.NewFuture[coretypes.MixCoordClient]()),
	)
	catalog.EXPECT().GetCChannel(mock.Anything).Return(nil, nil)
	catalog.EXPECT().SaveCChannel(mock.Anything, mock.Anything).Return(nil)
	catalog.EXPECT().GetVersion(mock.Anything).Return(nil, nil)
	catalog.EXPECT().SaveVersion(mock.Anything, mock.Anything).Return(nil).Maybe()
	catalog.EXPECT().GetReplicateConfiguration(mock.Anything).Return(nil, nil)

	ctx := context.Background()
	b, err := balancer.RecoverBalancer(ctx, newStaticChannelProvider("initial-channel"))
	assert.NoError(t, err)
	assert.NotNil(t, b)
	defer b.Close()

	// waitForBalanceRound requests a balance round and blocks until it has
	// completed. The first Trigger's future is set inside apply() before the
	// round runs, so the collected signal only proves a round started; the
	// second Trigger's future is set only when the execute loop returns to
	// the select, which is after the in-flight round finished. That makes
	// every assertion after this helper ordered after the cleanup ran.
	waitForBalanceRound := func() {
		assert.NoError(t, b.Trigger(ctx)) // request a round
		select {
		case <-collected: // that (or a later) round has started
		case <-time.After(30 * time.Second):
			t.Fatal("no balance round observed")
		}
		assert.NoError(t, b.Trigger(ctx)) // returns only after the in-flight round completed
	}
	// Drain any signals left by rounds before the freeze request was applied.
	drainCollected := func() {
		for {
			select {
			case <-collected:
			default:
				return
			}
		}
	}
	waitForBalanceRound()

	// freeze node 3, which is in session but not in the primary RG status view.
	resp, err := b.UpdateBalancePolicy(ctx, &streamingpb.UpdateWALBalancePolicyRequest{
		Config: &streamingpb.WALBalancePolicyConfig{AllowRebalance: true},
		Nodes: &streamingpb.WALBalancePolicyNodes{
			FreezeNodeIds: []int64{3},
		},
	})
	assert.NoError(t, err)
	assert.ElementsMatch(t, []int64{3}, resp.FreezeNodeIds)

	// Force one full balance round after the freeze: the cleanup in
	// fetchStreamingNodeStatus must run and must NOT unfreeze node 3.
	drainCollected()
	waitForBalanceRound()

	// node 3 must still be frozen: excluded from available nodes and still
	// tracked in the freeze set.
	nodes, err := b.GetAvailableStreamingNodes(ctx)
	assert.NoError(t, err)
	assert.NotContains(t, nodes, int64(3))
	resp, err = b.UpdateBalancePolicy(ctx, &streamingpb.UpdateWALBalancePolicyRequest{
		Config: &streamingpb.WALBalancePolicyConfig{AllowRebalance: true},
	})
	assert.NoError(t, err)
	assert.ElementsMatch(t, []int64{3}, resp.FreezeNodeIds)

	// The freeze must still be released when the node genuinely leaves the
	// session, otherwise freezeNodes accumulates dead IDs.
	allNodesMu.Lock()
	delete(allNodes, 3)
	allNodesMu.Unlock()
	drainCollected()
	waitForBalanceRound()
	resp, err = b.UpdateBalancePolicy(ctx, &streamingpb.UpdateWALBalancePolicyRequest{
		Config: &streamingpb.WALBalancePolicyConfig{AllowRebalance: true},
	})
	assert.NoError(t, err)
	assert.Empty(t, resp.FreezeNodeIds)
}

func TestBalancerWaitUntilSchemaDropReady(t *testing.T) {
	paramtable.Init()
	oldRootPath := paramtable.Get().EtcdCfg.RootPath.SwapTempValue(fmt.Sprintf("schema-drop-ready-%d", time.Now().UnixNano()))
	oldMetaSubPath := paramtable.Get().EtcdCfg.MetaSubPath.SwapTempValue("meta")
	oldExpectedStreamingNodeNum := paramtable.Get().StreamingCfg.WALBalancerExpectedInitialStreamingNodeNum.SwapTempValue("0")
	defer paramtable.Get().EtcdCfg.RootPath.SwapTempValue(oldRootPath)
	defer paramtable.Get().EtcdCfg.MetaSubPath.SwapTempValue(oldMetaSubPath)
	defer paramtable.Get().StreamingCfg.WALBalancerExpectedInitialStreamingNodeNum.SwapTempValue(oldExpectedStreamingNodeNum)
	metaRoot := paramtable.Get().EtcdCfg.MetaRootPath.GetValue()

	etcdClient, _ := kvfactory.GetEtcdAndPath()
	channel.ResetStaticPChannelStatsManager()
	channel.RecoverPChannelStatsManager([]string{})

	streamingNodeManager := mock_manager.NewMockManagerClient(t)
	streamingNodeManager.EXPECT().WatchNodeChanged(mock.Anything).Return(make(chan struct{}), nil).Maybe()
	streamingNodeManager.EXPECT().Assign(mock.Anything, mock.Anything).Return(nil).Maybe()
	streamingNodeManager.EXPECT().Remove(mock.Anything, mock.Anything).Return(nil).Maybe()
	streamingNodeManager.EXPECT().GetAllStreamingNodes(mock.Anything).Return(map[int64]*types.StreamingNodeInfoWithResourceGroup{}, nil).Maybe()
	streamingNodeManager.EXPECT().CollectAllStatus(mock.Anything, mock.Anything).Return(map[int64]*types.StreamingNodeStatus{}, nil).Maybe()

	catalog := mock_metastore.NewMockStreamingCoordCataLog(t)
	s := sessionutil.NewMockSession(t)
	s.EXPECT().GetRegisteredRevision().Return(int64(1))
	resource.InitForTest(
		resource.OptETCD(etcdClient),
		resource.OptStreamingCatalog(catalog),
		resource.OptStreamingManagerClient(streamingNodeManager),
		resource.OptSession(&balanceTestSession{SessionInterface: s}),
		resource.OptTopologyCatalog(catalogkv.NewReplicaTopologyCatalog(etcdkv.NewEtcdKV(etcdClient, paramtable.Get().EtcdCfg.MetaRootPath.GetValue()))),
		resource.OptMixCoordClient(syncutil.NewFuture[coretypes.MixCoordClient]()),
	)
	catalog.EXPECT().GetCChannel(mock.Anything).Return(&streamingpb.CChannelMeta{Pchannel: "schema-drop-ready-channel"}, nil)
	catalog.EXPECT().GetVersion(mock.Anything).Return(nil, nil)
	savedVersions := make(chan int64, 4)
	catalog.EXPECT().SaveVersion(mock.Anything, mock.Anything).Run(func(_ context.Context, version *streamingpb.StreamingVersion) {
		savedVersions <- version.GetVersion()
	}).Return(nil).Maybe()
	catalog.EXPECT().GetReplicateConfiguration(mock.Anything).Return(nil, nil)

	ctx := context.Background()
	b, err := balancer.RecoverBalancer(ctx, newStaticChannelProvider())
	if !assert.NoError(t, err) {
		return
	}
	defer b.Close()

	waitCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()

	readyProxyKey := path.Join(metaRoot, sessionutil.DefaultServiceRoot, typeutil.ProxyRole+"-ready")
	putProxySession(t, waitCtx, readyProxyKey, "3.0.0-beta")
	defer resource.Resource().ETCD().Delete(context.Background(), readyProxyKey)

	legacyProxyKey := path.Join(metaRoot, sessionutil.DefaultServiceRoot, typeutil.ProxyRole+"-legacy")
	putProxySession(t, waitCtx, legacyProxyKey, "2.6.6")
	defer resource.Resource().ETCD().Delete(context.Background(), legacyProxyKey)

	cancelCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	err = b.WaitUntilSchemaDropReady(cancelCtx)
	cancel()
	assert.ErrorIs(t, err, context.DeadlineExceeded)

	waitDone := make(chan error, 1)
	go func() {
		waitDone <- b.WaitUntilSchemaDropReady(context.Background())
	}()
	select {
	case err := <-waitDone:
		assert.NoError(t, err)
		assert.Fail(t, "schema drop readiness should wait for legacy Proxy sessions")
	case <-time.After(100 * time.Millisecond):
	}

	_, err = resource.Resource().ETCD().Delete(context.Background(), legacyProxyKey)
	assert.NoError(t, err)
	select {
	case err := <-waitDone:
		assert.NoError(t, err)
	case <-time.After(3 * time.Second):
		assert.Fail(t, "schema drop readiness did not unblock after legacy Proxy session disappeared")
	}
	assertSavedStreamingVersion(t, savedVersions, channel.StreamingVersion300)
}

func TestBalancerWaitUntilSchemaDropReadySkipsAfterPersistedVersion(t *testing.T) {
	paramtable.Init()
	oldRootPath := paramtable.Get().EtcdCfg.RootPath.SwapTempValue(fmt.Sprintf("schema-drop-ready-skip-%d", time.Now().UnixNano()))
	oldMetaSubPath := paramtable.Get().EtcdCfg.MetaSubPath.SwapTempValue("meta")
	oldExpectedStreamingNodeNum := paramtable.Get().StreamingCfg.WALBalancerExpectedInitialStreamingNodeNum.SwapTempValue("0")
	defer paramtable.Get().EtcdCfg.RootPath.SwapTempValue(oldRootPath)
	defer paramtable.Get().EtcdCfg.MetaSubPath.SwapTempValue(oldMetaSubPath)
	defer paramtable.Get().StreamingCfg.WALBalancerExpectedInitialStreamingNodeNum.SwapTempValue(oldExpectedStreamingNodeNum)
	metaRoot := paramtable.Get().EtcdCfg.MetaRootPath.GetValue()

	etcdClient, _ := kvfactory.GetEtcdAndPath()
	channel.ResetStaticPChannelStatsManager()
	channel.RecoverPChannelStatsManager([]string{})

	streamingNodeManager := mock_manager.NewMockManagerClient(t)
	streamingNodeManager.EXPECT().WatchNodeChanged(mock.Anything).Return(make(chan struct{}), nil).Maybe()
	streamingNodeManager.EXPECT().Assign(mock.Anything, mock.Anything).Return(nil).Maybe()
	streamingNodeManager.EXPECT().Remove(mock.Anything, mock.Anything).Return(nil).Maybe()
	streamingNodeManager.EXPECT().GetAllStreamingNodes(mock.Anything).Return(map[int64]*types.StreamingNodeInfoWithResourceGroup{}, nil).Maybe()
	streamingNodeManager.EXPECT().CollectAllStatus(mock.Anything, mock.Anything).Return(map[int64]*types.StreamingNodeStatus{}, nil).Maybe()

	catalog := mock_metastore.NewMockStreamingCoordCataLog(t)
	s := sessionutil.NewMockSession(t)
	s.EXPECT().GetRegisteredRevision().Return(int64(1))
	resource.InitForTest(
		resource.OptETCD(etcdClient),
		resource.OptStreamingCatalog(catalog),
		resource.OptStreamingManagerClient(streamingNodeManager),
		resource.OptSession(&balanceTestSession{SessionInterface: s}),
		resource.OptTopologyCatalog(catalogkv.NewReplicaTopologyCatalog(etcdkv.NewEtcdKV(etcdClient, paramtable.Get().EtcdCfg.MetaRootPath.GetValue()))),
		resource.OptMixCoordClient(syncutil.NewFuture[coretypes.MixCoordClient]()),
	)
	catalog.EXPECT().GetCChannel(mock.Anything).Return(&streamingpb.CChannelMeta{Pchannel: "schema-drop-ready-skip-channel"}, nil)
	catalog.EXPECT().GetVersion(mock.Anything).Return(&streamingpb.StreamingVersion{Version: channel.StreamingVersion300}, nil)
	catalog.EXPECT().GetReplicateConfiguration(mock.Anything).Return(nil, nil)

	ctx := context.Background()
	legacyProxyKey := path.Join(metaRoot, sessionutil.DefaultServiceRoot, typeutil.ProxyRole+"-legacy")
	putProxySession(t, ctx, legacyProxyKey, "2.6.6")
	defer resource.Resource().ETCD().Delete(context.Background(), legacyProxyKey)

	b, err := balancer.RecoverBalancer(ctx, newStaticChannelProvider())
	if !assert.NoError(t, err) {
		return
	}
	defer b.Close()

	waitCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	assert.NoError(t, b.WaitUntilSchemaDropReady(waitCtx))
}

func putProxySession(t *testing.T, ctx context.Context, key string, version string) {
	t.Helper()

	raw := sessionutil.SessionRaw{Version: version, ServerID: 1}
	data, err := json.Marshal(raw)
	assert.NoError(t, err)
	_, err = resource.Resource().ETCD().Put(ctx, key, string(data))
	assert.NoError(t, err)
}

func assertSavedStreamingVersion(t *testing.T, savedVersions <-chan int64, expected int64) {
	t.Helper()

	for {
		select {
		case version := <-savedVersions:
			if version == expected {
				return
			}
		default:
			assert.Failf(t, "streaming version was not saved", "expected version %d", expected)
			return
		}
	}
}

// staticChannelProvider is a test helper implementing balancer.ChannelProvider with static channels.
type staticChannelProvider struct {
	channels []string
	ch       chan []string
}

func newStaticChannelProvider(channels ...string) *staticChannelProvider {
	return &staticChannelProvider{
		channels: channels,
		ch:       make(chan []string),
	}
}

func (p *staticChannelProvider) GetInitialChannels() []string {
	return p.channels
}

func (p *staticChannelProvider) NewIncomingChannels() <-chan []string {
	return p.ch
}

func (p *staticChannelProvider) Close() {}

// balanceTestSession supplies the linearizable Session inventory to the
// control loop. Gate-only tests use an empty inventory.
type balanceTestSession struct {
	sessionutil.SessionInterface
	list func() map[string]*sessionutil.Session
}

func (s *balanceTestSession) GetSessions(context.Context, string) (map[string]*sessionutil.Session, int64, error) {
	if s.list == nil {
		return nil, 1, nil
	}
	return s.list(), 1, nil
}

func TestBalancer_FailoverToBackupRGWithStalePrimarySession(t *testing.T) {
	paramtable.Init()
	oldPrimaryRG := paramtable.Get().StreamingCfg.PrimaryResourceGroup.SwapTempValue("rg1")
	oldExpectedNum := paramtable.Get().StreamingCfg.WALBalancerExpectedInitialStreamingNodeNum.SwapTempValue("0")
	oldGrace := paramtable.Get().StreamingCfg.WALBalancerNodeLostGracePeriod.SwapTempValue("0")
	defer paramtable.Get().StreamingCfg.PrimaryResourceGroup.SwapTempValue(oldPrimaryRG)
	defer paramtable.Get().StreamingCfg.WALBalancerExpectedInitialStreamingNodeNum.SwapTempValue(oldExpectedNum)
	defer paramtable.Get().StreamingCfg.WALBalancerNodeLostGracePeriod.SwapTempValue(oldGrace)

	etcdClient, _ := kvfactory.GetEtcdAndPath()
	channel.ResetStaticPChannelStatsManager()
	channel.RecoverPChannelStatsManager([]string{})

	assignedToRG2 := make(chan struct{})
	var assignOnce sync.Once
	var removedIDs []int64
	var mu sync.Mutex

	streamingNodeManager := mock_manager.NewMockManagerClient(t)
	streamingNodeManager.EXPECT().WatchNodeChanged(mock.Anything).Return(make(chan struct{}), nil)
	// Stale primary node 7 is still in etcd sessions alongside healthy backup node 6.
	streamingNodeManager.EXPECT().GetAllStreamingNodes(mock.Anything).Return(map[int64]*types.StreamingNodeInfoWithResourceGroup{
		7: {StreamingNodeInfo: types.StreamingNodeInfo{ServerID: 7, Address: "localhost:7"}, ResourceGroup: "rg1"},
		6: {StreamingNodeInfo: types.StreamingNodeInfo{ServerID: 6, Address: "localhost:6"}, ResourceGroup: "rg2"},
	}, nil).Maybe()
	// CollectAllStatus falls back to RG2 (node 6) when RG1 (node 7) is unreachable/unhealthy.
	streamingNodeManager.EXPECT().CollectAllStatus(mock.Anything, "rg1").Return(map[int64]*types.StreamingNodeStatus{
		6: {StreamingNodeInfo: types.StreamingNodeInfo{ServerID: 6, Address: "localhost:6"}},
	}, nil)
	streamingNodeManager.EXPECT().Remove(mock.Anything, mock.Anything).RunAndReturn(
		func(_ context.Context, assignment types.PChannelInfoAssigned) error {
			mu.Lock()
			removedIDs = append(removedIDs, assignment.Node.ServerID)
			mu.Unlock()
			return nil
		})
	streamingNodeManager.EXPECT().Assign(mock.Anything, mock.Anything).RunAndReturn(
		func(_ context.Context, assignment types.PChannelInfoAssigned) error {
			assert.Equal(t, int64(6), assignment.Node.ServerID)
			assignOnce.Do(func() { close(assignedToRG2) })
			return nil
		})

	catalog := mock_metastore.NewMockStreamingCoordCataLog(t)
	s := sessionutil.NewMockSession(t)
	s.EXPECT().GetRegisteredRevision().Return(int64(1)).Maybe()
	resource.InitForTest(
		resource.OptETCD(etcdClient),
		resource.OptStreamingCatalog(catalog),
		resource.OptStreamingManagerClient(streamingNodeManager),
		resource.OptSession(s),
	)
	catalog.EXPECT().GetCChannel(mock.Anything).Return(nil, nil).Maybe()
	catalog.EXPECT().SaveCChannel(mock.Anything, mock.Anything).Return(nil).Maybe()
	catalog.EXPECT().GetVersion(mock.Anything).Return(&streamingpb.StreamingVersion{Version: channel.StreamingVersion260}, nil).Maybe()
	catalog.EXPECT().ListPChannel(mock.Anything).Return([]*streamingpb.PChannelMeta{
		{
			Channel: &streamingpb.PChannelInfo{
				Name:       "test-channel-1",
				Term:       4,
				AccessMode: streamingpb.PChannelAccessMode_PCHANNEL_ACCESS_READWRITE,
			},
			State: streamingpb.PChannelMetaState_PCHANNEL_META_STATE_ASSIGNED,
			Node:  &streamingpb.StreamingNodeInfo{ServerId: 7},
		},
	}, nil)
	catalog.EXPECT().SavePChannels(mock.Anything, mock.Anything).Return(nil).Maybe()
	catalog.EXPECT().GetReplicateConfiguration(mock.Anything).Return(nil, nil).Maybe()

	ctx := context.Background()
	b, err := balancer.RecoverBalancer(ctx, newStaticChannelProvider("test-channel-1"))
	require.NoError(t, err)
	defer b.Close()

	require.NoError(t, b.Trigger(ctx))
	select {
	case <-assignedToRG2:
	case <-time.After(10 * time.Second):
		t.Fatal("channel did not fail over to backup RG node 6")
	}

	mu.Lock()
	defer mu.Unlock()
	assert.Contains(t, removedIDs, int64(7))
}

func TestBalancer_FailoverWaitsForRemoveDeadlineExceededBeforeAssign(t *testing.T) {
	paramtable.Init()
	oldPrimaryRG := paramtable.Get().StreamingCfg.PrimaryResourceGroup.SwapTempValue("rg1")
	oldExpectedNum := paramtable.Get().StreamingCfg.WALBalancerExpectedInitialStreamingNodeNum.SwapTempValue("0")
	oldGrace := paramtable.Get().StreamingCfg.WALBalancerNodeLostGracePeriod.SwapTempValue("0")
	defer paramtable.Get().StreamingCfg.PrimaryResourceGroup.SwapTempValue(oldPrimaryRG)
	defer paramtable.Get().StreamingCfg.WALBalancerExpectedInitialStreamingNodeNum.SwapTempValue(oldExpectedNum)
	defer paramtable.Get().StreamingCfg.WALBalancerNodeLostGracePeriod.SwapTempValue(oldGrace)

	etcdClient, _ := kvfactory.GetEtcdAndPath()
	channel.ResetStaticPChannelStatsManager()
	channel.RecoverPChannelStatsManager([]string{})

	nodeChanged := make(chan struct{}, 1)
	firstRemoveFailed := make(chan struct{})
	assignedToRG2 := make(chan struct{})
	var firstRemoveOnce sync.Once
	var assignOnce sync.Once
	var removeAttempts atomic.Int32
	var assignCalls atomic.Int32
	var sessionExpired atomic.Bool

	streamingNodeManager := mock_manager.NewMockManagerClient(t)
	streamingNodeManager.EXPECT().WatchNodeChanged(mock.Anything).Return(nodeChanged, nil)
	streamingNodeManager.EXPECT().GetAllStreamingNodes(mock.Anything).RunAndReturn(
		func(context.Context) (map[int64]*types.StreamingNodeInfoWithResourceGroup, error) {
			nodes := map[int64]*types.StreamingNodeInfoWithResourceGroup{
				6: {StreamingNodeInfo: types.StreamingNodeInfo{ServerID: 6, Address: "localhost:6"}, ResourceGroup: "rg2"},
			}
			if !sessionExpired.Load() {
				nodes[7] = &types.StreamingNodeInfoWithResourceGroup{
					StreamingNodeInfo: types.StreamingNodeInfo{ServerID: 7, Address: "localhost:7"},
					ResourceGroup:     "rg1",
				}
			}
			return nodes, nil
		}).Maybe()
	streamingNodeManager.EXPECT().CollectAllStatus(mock.Anything, "rg1").Return(map[int64]*types.StreamingNodeStatus{
		6: {StreamingNodeInfo: types.StreamingNodeInfo{ServerID: 6, Address: "localhost:6"}},
	}, nil)
	// Remove hits context.DeadlineExceeded while stale node 7 is unreachable with an active session;
	// Assign must not run until Remove later returns ErrNotAlive after node 7's session expires.
	// On retry, AssignPChannels may also include the aborted term on node 6 in AssignHistories,
	// which returns nil via SkippedOperation.
	streamingNodeManager.EXPECT().Remove(mock.Anything, mock.Anything).RunAndReturn(
		func(_ context.Context, assignment types.PChannelInfoAssigned) error {
			if assignment.Node.ServerID != 7 {
				return nil
			}
			removeAttempts.Add(1)
			if !sessionExpired.Load() {
				firstRemoveOnce.Do(func() { close(firstRemoveFailed) })
				return context.DeadlineExceeded
			}
			return types.ErrNotAlive
		})
	streamingNodeManager.EXPECT().Assign(mock.Anything, mock.Anything).RunAndReturn(
		func(_ context.Context, assignment types.PChannelInfoAssigned) error {
			assert.Equal(t, int64(6), assignment.Node.ServerID)
			assert.GreaterOrEqual(t, removeAttempts.Load(), int32(2))
			assignCalls.Add(1)
			assignOnce.Do(func() { close(assignedToRG2) })
			return nil
		})

	catalog := mock_metastore.NewMockStreamingCoordCataLog(t)
	s := sessionutil.NewMockSession(t)
	s.EXPECT().GetRegisteredRevision().Return(int64(1)).Maybe()
	resource.InitForTest(
		resource.OptETCD(etcdClient),
		resource.OptStreamingCatalog(catalog),
		resource.OptStreamingManagerClient(streamingNodeManager),
		resource.OptSession(s),
	)
	catalog.EXPECT().GetCChannel(mock.Anything).Return(nil, nil).Maybe()
	catalog.EXPECT().SaveCChannel(mock.Anything, mock.Anything).Return(nil).Maybe()
	catalog.EXPECT().GetVersion(mock.Anything).Return(&streamingpb.StreamingVersion{Version: channel.StreamingVersion260}, nil).Maybe()
	catalog.EXPECT().ListPChannel(mock.Anything).Return([]*streamingpb.PChannelMeta{
		{
			Channel: &streamingpb.PChannelInfo{
				Name:       "test-channel-1",
				Term:       4,
				AccessMode: streamingpb.PChannelAccessMode_PCHANNEL_ACCESS_READWRITE,
			},
			State: streamingpb.PChannelMetaState_PCHANNEL_META_STATE_ASSIGNED,
			Node:  &streamingpb.StreamingNodeInfo{ServerId: 7},
		},
	}, nil)
	catalog.EXPECT().SavePChannels(mock.Anything, mock.Anything).Return(nil).Maybe()
	catalog.EXPECT().GetReplicateConfiguration(mock.Anything).Return(nil, nil).Maybe()

	ctx := context.Background()
	b, err := balancer.RecoverBalancer(ctx, newStaticChannelProvider("test-channel-1"))
	require.NoError(t, err)
	defer b.Close()

	// Wait for the initial round triggered by RecoverBalancer (or Trigger) to hit Remove timeout without assigning.
	select {
	case <-firstRemoveFailed:
	case <-time.After(10 * time.Second):
		t.Fatal("initial Remove attempt was not invoked")
	}
	assert.Zero(t, assignCalls.Load())

	// Simulate node 7's etcd session expiring so Remove returns ErrNotAlive on the next balance round.
	sessionExpired.Store(true)
	select {
	case nodeChanged <- struct{}{}:
	default:
	}

	select {
	case <-assignedToRG2:
	case <-time.After(10 * time.Second):
		t.Fatal("channel did not assign to backup RG node 6 after session expiry")
	}
	assert.Equal(t, int32(1), assignCalls.Load())
}
