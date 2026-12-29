package nodeview

import (
	"context"
	"sync"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	qnmanager "github.com/milvus-io/milvus/internal/querynodev2/client/manager"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/internal/views/coord/balancer/api"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type fakeQueryNodeClient struct{}

type fakeResourceGroupManager struct{}

// Source methods are patched with mockey; no alternative publisher implementation.
func (*fakeQueryNodeClient) RegisterQueryNodeListener(context.Context, func(*qnmanager.NodeSnapshot)) (func(), error) {
	panic("mock with mockey")
}

func (*fakeResourceGroupManager) RegisterResourceGroupListener(func(map[string][]int64)) func() {
	panic("mock with mockey")
}

func TestQueryNodePublisherReplayAndTransitions(t *testing.T) {
	var onNodes func(*qnmanager.NodeSnapshot)
	var onGroups func(map[string][]int64)
	detached := 0
	nodes := mockey.Mock((*fakeQueryNodeClient).RegisterQueryNodeListener).To(func(_ *fakeQueryNodeClient, _ context.Context, fn func(*qnmanager.NodeSnapshot)) (func(), error) {
		onNodes = fn
		fn(&qnmanager.NodeSnapshot{Version: typeutil.VersionInt64(1), Nodes: map[int64]*qnmanager.NodeInfo{1: {ServerID: 1}, 2: {ServerID: 2}}})
		return func() { detached++ }, nil
	}).Build()
	defer nodes.UnPatch()
	groups := mockey.Mock((*fakeResourceGroupManager).RegisterResourceGroupListener).To(func(_ *fakeResourceGroupManager, fn func(map[string][]int64)) func() {
		onGroups = fn
		fn(map[string][]int64{"rg-b": {1}, "rg-a": {2}})
		return func() { detached++ }
	}).Build()
	defer groups.UnPatch()
	p, err := NewQueryNodePublisher(context.Background(), &fakeQueryNodeClient{}, &fakeResourceGroupManager{})
	require.NoError(t, err)
	var snapshots []*api.NodeSnapshot
	stop := p.RegisterNodeListener(func(prev, curr *api.NodeSnapshot) {
		if len(snapshots) == 0 {
			require.Nil(t, prev)
		} else {
			require.Same(t, snapshots[len(snapshots)-1], prev)
			require.Equal(t, prev.Version+1, curr.Version)
		}
		snapshots = append(snapshots, curr)
	})
	require.Len(t, snapshots, 1)
	baseline := snapshots[0]
	require.Same(t, baseline, p.Snapshot())
	require.EqualValues(t, 1, baseline.Version)
	require.Equal(t, "rg-b", baseline.Nodes[1].ResourceGroup)
	require.Equal(t, "rg-a", baseline.Nodes[2].ResourceGroup)
	onGroups(map[string][]int64{"rg-b": {1}, "rg-a": {2}})
	require.Len(t, snapshots, 1)
	// A cross-group swap and overlapping binding must resolve in one publication.
	onGroups(map[string][]int64{"rg-a": {1}, "rg-b": {1, 2}})
	require.Len(t, snapshots, 2)
	swapped := snapshots[1]
	require.Equal(t, "rg-a", swapped.Nodes[1].ResourceGroup)
	require.Equal(t, "rg-b", swapped.Nodes[2].ResourceGroup)
	require.Equal(t, "rg-b", baseline.Nodes[1].ResourceGroup)

	labels := map[string]string{sessionutil.LabelResourceGroup: "rg-label"}
	onNodes(&qnmanager.NodeSnapshot{Version: typeutil.VersionInt64(2), Nodes: map[int64]*qnmanager.NodeInfo{
		1: {ServerID: 1, ServerLabels: labels, Stopping: true}, 2: {ServerID: 2}, 3: {ServerID: 3},
	}})
	require.Len(t, snapshots, 3)
	changed := snapshots[2]
	require.Same(t, swapped.Nodes[2], changed.Nodes[2])
	require.NotSame(t, swapped.Nodes[1], changed.Nodes[1])
	require.True(t, changed.Nodes[1].Stopping)
	require.False(t, swapped.Nodes[1].Stopping)
	require.Equal(t, "rg-label", changed.Nodes[1].ResourceGroup)
	require.True(t, changed.Nodes[3].Alive)
	require.Empty(t, changed.Nodes[3].ResourceGroup)
	labels[sessionutil.LabelResourceGroup] = "mutated"
	onGroups(map[string][]int64{"rg-b": {2}})
	onNodes(nil)
	onNodes(&qnmanager.NodeSnapshot{Version: typeutil.VersionInt64(1)})
	require.Same(t, changed, p.Snapshot())
	require.Len(t, snapshots, 3)

	p.PublishNodeDown(1)
	require.Len(t, snapshots, 4)
	require.NotContains(t, snapshots[3].Nodes, int64(1))
	onNodes(&qnmanager.NodeSnapshot{Version: typeutil.VersionInt64(4), Nodes: map[int64]*qnmanager.NodeInfo{
		1: {ServerID: 1}, 2: {ServerID: 2}, 3: {ServerID: 3},
	}})
	onGroups(map[string][]int64{"rg-b": {1, 2}})
	onNodes(&qnmanager.NodeSnapshot{Version: typeutil.VersionInt64(3)})
	p.PublishNodeDown(1)
	require.Len(t, snapshots, 4, "invalidation survives both sources and stale removals")
	onNodes(&qnmanager.NodeSnapshot{Version: typeutil.VersionInt64(5), Nodes: map[int64]*qnmanager.NodeInfo{2: {ServerID: 2}, 3: {ServerID: 3}}})
	p.PublishNodeDown(1)
	require.NotContains(t, p.facts, int64(1))
	require.Len(t, snapshots, 4)
	onNodes(&qnmanager.NodeSnapshot{Version: typeutil.VersionInt64(6), Nodes: map[int64]*qnmanager.NodeInfo{1: {ServerID: 1}}})
	require.Len(t, snapshots, 5)
	require.Len(t, snapshots[4].Nodes, 1)
	require.Equal(t, "rg-b", snapshots[4].Nodes[1].ResourceGroup)
	stop()
	onNodes(&qnmanager.NodeSnapshot{Version: typeutil.VersionInt64(7)})
	require.Empty(t, p.Snapshot().Nodes)
	require.Len(t, snapshots, 5)
	p.Close()
	require.Equal(t, 2, detached)
}

func TestQueryNodePublisherConcurrentReplay(t *testing.T) {
	p := newQueryNodePublisher()
	var wg sync.WaitGroup
	var seen *api.NodeSnapshot
	var baselines int
	stop := p.RegisterNodeListener(func(prev, curr *api.NodeSnapshot) {
		if prev == nil {
			baselines++
		}
		if seen != prev {
			t.Error("discontinuous transition")
		}
		seen = curr
	})
	require.Equal(t, &api.NodeSnapshot{Nodes: map[int64]*api.NodeInfo{}}, seen)
	for id := int64(1); id <= 50; id++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			p.onNodes(&qnmanager.NodeSnapshot{Version: typeutil.VersionInt64(id), Nodes: map[int64]*qnmanager.NodeInfo{id: {ServerID: id}}})
		}()
		go func() {
			defer wg.Done()
			var last *api.NodeSnapshot
			unsubscribe := p.RegisterNodeListener(func(prev, curr *api.NodeSnapshot) {
				if prev != last {
					t.Error("missed or duplicate replay")
				}
				last = curr
			})
			unsubscribe()
			if last == nil {
				t.Error("missing baseline")
			}
		}()
	}
	wg.Wait()
	stop()
	require.Equal(t, 1, baselines)
	require.Same(t, p.Snapshot(), seen)
	require.Len(t, seen.Nodes, 1)
	require.Contains(t, seen.Nodes, int64(50))
}

func TestQueryNodePublisherFailedDiscoveryUnsubscribesGroups(t *testing.T) {
	detached := false
	nodes := mockey.Mock((*fakeQueryNodeClient).RegisterQueryNodeListener).Return(nil, context.Canceled).Build()
	defer nodes.UnPatch()
	groups := mockey.Mock((*fakeResourceGroupManager).RegisterResourceGroupListener).Return(func() { detached = true }).Build()
	defer groups.UnPatch()
	publisher, err := NewQueryNodePublisher(t.Context(), &fakeQueryNodeClient{}, &fakeResourceGroupManager{})
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, publisher)
	require.True(t, detached)
}
