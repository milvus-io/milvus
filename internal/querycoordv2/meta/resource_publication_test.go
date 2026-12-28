package meta

import (
	"sync"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/rgpb"
	"github.com/milvus-io/milvus/internal/metastore/kv/querycoord"
	"github.com/milvus-io/milvus/internal/querycoordv2/session"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestResourceGroupPublicationFollowsCommittedMembership(t *testing.T) {
	paramtable.Init()
	save := mockey.Mock(querycoord.Catalog.SaveResourceGroup).Return(nil).Build()
	defer save.UnPatch()
	nodes := session.NewNodeManager()
	nodes.Add(session.NewNodeInfo(session.ImmutableNodeInfo{NodeID: 10}))
	manager := NewResourceManager(querycoord.NewCatalog(nil), nodes)
	var seen [][]int64
	stop := manager.RegisterResourceGroupListener(func(groups map[string][]int64) {
		seen = append(seen, groups[DefaultResourceGroupName])
	})
	require.Len(t, seen, 1)
	require.Empty(t, seen[0])
	manager.HandleNodeUp(t.Context(), 10)
	require.Len(t, seen, 2)
	require.Equal(t, []int64{10}, seen[1])
	save.UnPatch()
	failure := mockey.Mock(querycoord.Catalog.SaveResourceGroup).Return(merr.WrapErrServiceUnavailableMsg("persistence failed")).Build()
	defer failure.UnPatch()
	require.Panics(t, func() { manager.HandleNodeDown(t.Context(), 10) })
	require.Len(t, seen, 2, "failed persistence must not change published membership")
	failure.UnPatch()
	save = mockey.Mock(querycoord.Catalog.SaveResourceGroup).Return(nil).Build()
	defer save.UnPatch()
	manager.HandleNodeDown(t.Context(), 10)
	require.Len(t, seen, 3)
	require.Empty(t, seen[2])
	require.Equal(t, []int64{10}, seen[1])
	stop()
	manager.HandleNodeUp(t.Context(), 10)
	require.Len(t, seen, 3)
}

func TestResourceGroupBatchPublication(t *testing.T) {
	paramtable.Init()
	ctx := t.Context()
	nodes := session.NewNodeManager()
	nodes.Add(session.NewNodeInfo(session.ImmutableNodeInfo{NodeID: 10}))
	manager := NewResourceManager(querycoord.NewCatalog(nil), nodes)
	defer mockey.Mock(querycoord.Catalog.GetResourceGroups).Return([]*querypb.ResourceGroup{
		{Name: "z_src", Capacity: 1, Nodes: []int64{10}},
		{Name: "a_dst", Config: newResourceGroupConfig(0, 0)},
	}, nil).Build().UnPatch()
	defer mockey.Mock(querycoord.Catalog.SaveResourceGroup).Return(nil).Build().UnPatch()
	defer mockey.Mock(querycoord.Catalog.RemoveResourceGroup).Return(nil).Build().UnPatch()
	var snapshots []map[string][]int64
	defer manager.RegisterResourceGroupListener(func(groups map[string][]int64) {
		snapshots = append(snapshots, groups)
	})()
	require.Len(t, snapshots, 1)
	require.Len(t, snapshots[0], 1)
	require.NoError(t, manager.Recover(ctx))
	require.Len(t, snapshots, 2)
	require.Len(t, snapshots[1], 3)
	require.Equal(t, []int64{10}, snapshots[1]["z_src"])
	require.Empty(t, snapshots[1]["a_dst"])

	// The destination sorts before the source in transferNodesOnRGSwap.
	require.NoError(t, manager.AlterResourceGroups(ctx, map[string]*rgpb.ResourceGroupConfig{
		"z_src": newResourceGroupConfig(0, 0), "a_dst": newResourceGroupConfig(1, 1),
	}))
	require.Len(t, snapshots, 3)
	require.Equal(t, []int64{10}, snapshots[2]["a_dst"])
	require.Empty(t, snapshots[2]["z_src"])
	require.Equal(t, "a_dst", manager.GetResourceGroupByNodeID(10))
	require.NoError(t, manager.TransferNode(ctx, "a_dst", "z_src", 1))
	require.Len(t, snapshots, 4)
	require.Equal(t, []int64{10}, snapshots[3]["z_src"])
	require.Empty(t, snapshots[3]["a_dst"])
	require.Equal(t, "z_src", manager.GetResourceGroupByNodeID(10))

	manager.rwmutex.Lock()
	err := manager.transferNode(ctx, DefaultResourceGroupName, 10)
	manager.rwmutex.Unlock()
	require.NoError(t, err)
	require.Len(t, snapshots, 5)
	require.Empty(t, snapshots[4]["z_src"])
	require.Equal(t, []int64{10}, snapshots[4][DefaultResourceGroupName])
	require.Equal(t, DefaultResourceGroupName, manager.GetResourceGroupByNodeID(10))
	require.NoError(t, manager.DropResourceGroup(ctx, "a_dst"))
	require.Len(t, snapshots, 6)
	require.NotContains(t, snapshots[5], "a_dst")
	require.Equal(t, []int64{10}, snapshots[2]["a_dst"])
	require.Equal(t, []int64{10}, snapshots[1]["z_src"])
}

func TestFailedResourceGroupBatchesDoNotPublish(t *testing.T) {
	paramtable.Init()
	ctx := t.Context()
	manager := NewResourceManager(querycoord.NewCatalog(nil), session.NewNodeManager())
	var snapshots []map[string][]int64
	defer manager.RegisterResourceGroupListener(func(groups map[string][]int64) {
		snapshots = append(snapshots, groups)
	})()
	failure := merr.WrapErrServiceUnavailableMsg("catalog unavailable")
	defer mockey.Mock(querycoord.Catalog.GetResourceGroups).Return([]*querypb.ResourceGroup{
		{Name: "legacy", Capacity: 1, Nodes: []int64{10}},
	}, nil).Build().UnPatch()
	defer mockey.Mock(querycoord.Catalog.SaveResourceGroup).Return(failure).Build().UnPatch()
	defer mockey.Mock(querycoord.Catalog.RemoveResourceGroup).Return(failure).Build().UnPatch()
	require.ErrorIs(t, manager.Recover(ctx), failure)
	require.Empty(t, manager.GetResourceGroupByNodeID(10))
	require.Error(t, manager.AlterResourceGroups(ctx, map[string]*rgpb.ResourceGroupConfig{
		"first": newResourceGroupConfig(1, 1), "second": newResourceGroupConfig(0, 0),
	}))
	require.Error(t, manager.AlterResourceGroups(ctx, map[string]*rgpb.ResourceGroupConfig{"invalid": newResourceGroupConfig(2, 1)}))
	require.NoError(t, manager.DropResourceGroup(ctx, "missing"))
	require.Len(t, snapshots, 1)
	manager.rwmutex.Lock()
	manager.setupInMemResourceGroup(NewResourceGroup("empty", newResourceGroupConfig(0, 0), manager.nodeMgr))
	err := manager.transferNode(ctx, "empty", 10)
	manager.rwmutex.Unlock()
	require.Error(t, err)
	require.Error(t, manager.DropResourceGroup(ctx, "empty"))
	require.Len(t, snapshots, 2)
	require.Len(t, snapshots[1], 2)
	require.Contains(t, snapshots[1], "empty")
	require.NotNil(t, manager.GetResourceGroup(ctx, "empty"))
	require.Empty(t, manager.GetResourceGroupByNodeID(10))
}

func TestCheckIfResourceGroupDropableSerializesWithConcurrentUpdates(t *testing.T) {
	paramtable.Init()
	ctx := t.Context()
	nodes := session.NewNodeManager()
	nodes.Add(session.NewNodeInfo(session.ImmutableNodeInfo{NodeID: 10}))
	nodes.Add(session.NewNodeInfo(session.ImmutableNodeInfo{NodeID: 20}))
	manager := NewResourceManager(querycoord.NewCatalog(nil), nodes)
	defer mockey.Mock(querycoord.Catalog.SaveResourceGroup).Return(nil).Build().UnPatch()

	// Seed a dropping RG (limits=0) that still holds node 10, so
	// CheckIfResourceGroupDropable runs recoverRedundantNodeRG -> transferNode.
	manager.rwmutex.Lock()
	rg := NewResourceGroup("rg_drop", newResourceGroupConfig(0, 0), nodes)
	mrg := rg.CopyForWrite()
	mrg.AssignNode(10)
	manager.setupInMemResourceGroup(mrg.ToResourceGroup())
	manager.rwmutex.Unlock()

	var mu sync.Mutex
	var latest map[string][]int64
	defer manager.RegisterResourceGroupListener(func(groups map[string][]int64) {
		mu.Lock()
		latest = groups
		mu.Unlock()
	})()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for range 20 {
			ignored, err := manager.CheckIfResourceGroupDropable(ctx, "rg_drop")
			require.NoError(t, err)
			require.False(t, ignored)
		}
	}()
	go func() {
		defer wg.Done()
		for range 20 {
			manager.HandleNodeUp(ctx, 20)
			manager.HandleNodeDown(ctx, 20)
		}
	}()
	wg.Wait()

	require.Equal(t, DefaultResourceGroupName, manager.GetResourceGroupByNodeID(10))
	mu.Lock()
	defer mu.Unlock()
	require.Empty(t, latest["rg_drop"])
	require.Contains(t, latest[DefaultResourceGroupName], int64(10))
}
