package meta

import (
	"maps"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/rgpb"
	"github.com/milvus-io/milvus/internal/metastore/kv/querycoord"
	"github.com/milvus-io/milvus/internal/querycoordv2/session"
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
	stop := manager.RegisterResourceGroupListener(func(groups map[string][]int64, _ map[int64]bool) {
		if ids, ok := groups[DefaultResourceGroupName]; ok {
			seen = append(seen, append([]int64(nil), ids...))
		}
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

func TestResourceGroupBatchPublicationSeesCommittedIndexes(t *testing.T) {
	paramtable.Init()
	save := mockey.Mock(querycoord.Catalog.SaveResourceGroup).Return(nil).Build()
	defer save.UnPatch()
	nodes := session.NewNodeManager()
	manager := NewResourceManager(querycoord.NewCatalog(nil), nodes)
	for id, name := range map[int64]string{10: "y_src", 20: "z_src"} {
		nodes.Add(session.NewNodeInfo(session.ImmutableNodeInfo{NodeID: id}))
		group := NewResourceGroup(name, NewResourceGroupConfig(1, 1), nodes)
		group.nodes.Insert(id)
		manager.setupInMemResourceGroup(group)
	}

	// Observe the indexes at publication time under the existing write lock.
	// Calling the manager's getters here would try to acquire the lock again.
	var effective, physical map[string][]int64
	var reverse map[int64]string
	calls := 0
	stop := manager.RegisterResourceGroupListener(func(groups map[string][]int64, _ map[int64]bool) {
		calls++
		effective = groups
		physical = make(map[string][]int64, len(groups))
		for name := range groups {
			physical[name] = manager.groups[name].GetAllNodes()
		}
		reverse = maps.Clone(manager.nodeIDMap)
	})
	defer stop()
	require.Equal(t, 1, calls)
	require.Equal(t, map[int64]string{10: "y_src", 20: "z_src"}, reverse)
	require.NoError(t, manager.AlterResourceGroups(t.Context(), map[string]*rgpb.ResourceGroupConfig{
		"y_src": NewResourceGroupConfig(0, 0), "z_src": NewResourceGroupConfig(0, 0),
		"a_dst": NewResourceGroupConfig(1, 1), "b_dst": NewResourceGroupConfig(1, 1),
	}))
	require.Equal(t, 1, save.Times())
	require.Equal(t, 2, calls, "one replay and one committed batch")
	require.Equal(t, map[string][]int64{"y_src": {}, "z_src": {}, "a_dst": {10}, "b_dst": {20}}, physical)
	require.Equal(t, physical, effective)
	require.Equal(t, map[int64]string{10: "a_dst", 20: "b_dst"}, reverse)
}

func TestDropPrecheckPublishesWhileWriteLocked(t *testing.T) {
	paramtable.Init()
	save := mockey.Mock(querycoord.Catalog.SaveResourceGroup).Return(nil).Build()
	defer save.UnPatch()
	nodes := session.NewNodeManager()
	nodes.Add(session.NewNodeInfo(session.ImmutableNodeInfo{NodeID: 10}))
	manager := NewResourceManager(querycoord.NewCatalog(nil), nodes)
	source := NewResourceGroup("src", NewResourceGroupConfig(0, 0), nodes)
	source.nodes.Insert(10)
	manager.setupInMemResourceGroup(source)

	var protected []bool
	stop := manager.RegisterResourceGroupListener(func(groups map[string][]int64, _ map[int64]bool) {
		if len(groups[DefaultResourceGroupName]) == 0 {
			return
		}
		// Non-blocking probe of the lock at the transfer's publication point.
		unlocked := manager.rwmutex.TryRLock()
		if unlocked {
			manager.rwmutex.RUnlock()
		}
		protected = append(protected, !unlocked)
	})
	defer stop()
	ignored, err := manager.CheckIfResourceGroupDropable(t.Context(), "src")
	require.NoError(t, err)
	require.False(t, ignored)
	require.Equal(t, []bool{true}, protected)
}

func TestResourceGroupReplaysSuspensionWithoutBinding(t *testing.T) {
	paramtable.Init()
	nodes := session.NewNodeManager()
	nodes.Add(session.NewNodeInfo(session.ImmutableNodeInfo{NodeID: 10}))
	manager := NewResourceManager(querycoord.NewCatalog(nil), nodes)
	require.NoError(t, manager.SuspendNode(t.Context(), 10))
	var flags []bool
	stop := manager.RegisterResourceGroupListener(func(_ map[string][]int64, changed map[int64]bool) {
		if suspended, ok := changed[10]; ok {
			flags = append(flags, suspended)
		}
	})
	defer stop()
	require.Equal(t, []bool{true}, flags)
	require.NoError(t, manager.SuspendNode(t.Context(), 10))
	save := mockey.Mock(querycoord.Catalog.SaveResourceGroup).Return(merr.ErrServiceUnavailable).Build()
	defer save.UnPatch()
	manager.ResumeNode(t.Context(), 10)
	require.Equal(t, 1, manager.CheckIncomingNodeNum(t.Context()))
	require.Equal(t, []bool{true, false}, flags)
	require.NoError(t, manager.SuspendNode(t.Context(), 10))
	manager.HandleNodeDown(t.Context(), 10)
	require.Equal(t, []bool{true, false, true, false}, flags)
}
