package nodeview

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	qnmanager "github.com/milvus-io/milvus/internal/querynodev2/client/manager"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/internal/views/coord/balancer/api"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type fakeQueryNodeClient struct{}

type fakeResourceGroupManager struct{}

// Source methods are patched with mockey; no alternative publisher implementation.
func (*fakeQueryNodeClient) RegisterQueryNodeListener(context.Context, func(int64, *qnmanager.NodeInfo)) (func(), error) {
	panic("mock with mockey")
}

func (*fakeResourceGroupManager) RegisterResourceGroupListener(func(map[string][]int64, map[int64]bool)) func() {
	panic("mock with mockey")
}

func TestQueryNodePublisherReplayAndTransitions(t *testing.T) {
	var onNode func(int64, *qnmanager.NodeInfo)
	var onGroups func(map[string][]int64, map[int64]bool)
	detached := 0
	nodes := mockey.Mock((*fakeQueryNodeClient).RegisterQueryNodeListener).To(func(_ *fakeQueryNodeClient, _ context.Context, fn func(int64, *qnmanager.NodeInfo)) (func(), error) {
		onNode = fn
		fn(1, &qnmanager.NodeInfo{ServerID: 1, Address: "worker"})
		return func() { detached++ }, nil
	}).Build()
	defer nodes.UnPatch()
	groups := mockey.Mock((*fakeResourceGroupManager).RegisterResourceGroupListener).To(func(_ *fakeResourceGroupManager, fn func(map[string][]int64, map[int64]bool)) func() {
		onGroups = fn
		fn(map[string][]int64{"rg-b": {1}}, nil)
		return func() { detached++ }
	}).Build()
	defer groups.UnPatch()
	p, err := NewQueryNodePublisher(context.Background(), &fakeQueryNodeClient{}, &fakeResourceGroupManager{})
	require.NoError(t, err)
	require.False(t, p.Lookup(1).Lost())
	require.Zero(t, p.instances.Len())
	p.BeginSessions(1, map[int64]*Session{1: {ServerID: 1, Address: "worker", Worker: true}})
	p.FinishSessions()
	var values []*api.NodeInfo
	stop := p.RegisterNodeListener(func(id int64, node *api.NodeInfo) { require.Equal(t, int64(1), id); values = append(values, node) })
	require.Len(t, values, 1)
	require.Equal(t, "rg-b", values[0].ResourceGroup)
	require.NotZero(t, values[0].Generation)
	require.Equal(t, p.Lookup(1).Generation, values[0].Generation)
	onGroups(map[string][]int64{"rg-b": {1}}, nil)
	require.Len(t, values, 1)
	onGroups(map[string][]int64{"rg-a": {1}}, nil)
	require.Equal(t, "rg-a", values[len(values)-1].ResourceGroup)
	require.Greater(t, values[len(values)-1].Generation, values[0].Generation)
	stale := &qnmanager.NodeInfo{ServerID: 1, Address: "worker", Stopping: true, ServerLabels: map[string]string{sessionutil.LabelResourceGroup: "stale"}}
	onNode(1, stale)
	require.Equal(t, "rg-a", values[len(values)-1].ResourceGroup)
	require.False(t, values[len(values)-1].Stopping)
	// QC's dedicated label restricts the committed binding. Resolver labels
	// and Stopping cannot change the session decision in either direction.
	p.BeginSessions(2, map[int64]*Session{1: {ServerID: 1, Address: "worker", Worker: true, Labels: map[string]string{sessionutil.LabelResourceGroup: "rg-label"}}})
	p.FinishSessions()
	require.Empty(t, values[len(values)-1].ResourceGroup)
	require.True(t, values[len(values)-1].Alive)
	onGroups(map[string][]int64{"rg-label": {1}}, nil)
	require.Equal(t, "rg-label", values[len(values)-1].ResourceGroup)
	stale.ServerLabels[sessionutil.LabelResourceGroup] = "mutated"
	onGroups(map[string][]int64{"rg-a": nil}, nil)
	require.Equal(t, "rg-label", values[len(values)-1].ResourceGroup)
	onGroups(map[string][]int64{"rg-label": nil}, nil)
	require.Empty(t, values[len(values)-1].ResourceGroup)
	p.BeginSessions(3, map[int64]*Session{1: {ServerID: 1, Address: "worker", Worker: true}})
	p.FinishSessions()
	require.Equal(t, "rg-b", values[len(values)-1].ResourceGroup)
	p.BeginSessions(4, map[int64]*Session{1: {ServerID: 1, Address: "worker", Worker: true, Stopping: true}})
	p.FinishSessions()
	require.True(t, values[len(values)-1].Stopping)
	require.False(t, values[0].Stopping)
	onGroups(map[string][]int64{"rg-b": nil}, nil)
	require.True(t, values[len(values)-1].Alive)
	require.True(t, values[len(values)-1].Stopping)
	require.Empty(t, values[len(values)-1].ResourceGroup)
	onGroups(map[string][]int64{"rg-c": {1}}, nil)
	require.NotNil(t, values[len(values)-1])
	require.Empty(t, values[len(values)-1].ResourceGroup)
	p.BeginSessions(5, map[int64]*Session{1: nil})
	p.FinishSessions()
	require.Nil(t, values[len(values)-1])
	before := len(values)
	onNode(1, stale)
	onNode(1, nil)
	require.Len(t, values, before)
	require.Empty(t, p.routes)
	require.Zero(t, p.instances.Len())
	require.True(t, p.Lookup(1).Lost())
	count := len(values)
	stop()
	p.BeginSessions(6, map[int64]*Session{1: {ServerID: 1, Address: "worker", Worker: true}})
	p.FinishSessions()
	onNode(1, &qnmanager.NodeInfo{ServerID: 1, Address: "worker"})
	require.Len(t, values, count)
	p.Close()
	require.Equal(t, 2, detached)
}

func TestQueryNodePublisherConcurrentReplay(t *testing.T) {
	p := newQueryNodePublisher()
	sessions := make(map[int64]*Session)
	for id := int64(1); id <= 50; id++ {
		sessions[id] = &Session{ServerID: id, Address: "worker", Worker: true}
	}
	p.BeginSessions(1, sessions)
	p.FinishSessions()
	var wg sync.WaitGroup
	for id := int64(1); id <= 50; id++ {
		wg.Add(1)
		go func(id int64) {
			defer wg.Done()
			p.onNode(id, &qnmanager.NodeInfo{ServerID: id, Address: "worker", ServerLabels: map[string]string{sessionutil.LabelResourceGroup: "rg"}})
		}(id)
	}
	seen := make(map[int64]int)
	stop := p.RegisterNodeListener(func(id int64, _ *api.NodeInfo) { seen[id]++ })
	wg.Wait()
	stop()
	require.Len(t, seen, 50)
	for _, n := range seen {
		require.Equal(t, 1, n)
	}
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

func TestWorkerStreamRouteAndPublisherShutdown(t *testing.T) {
	p := newQueryNodePublisher()
	defer p.Close()
	worker := &Session{ServerID: 1, Worker: true, Address: "worker", LeaseID: 5}
	p.onNode(1, &qnmanager.NodeInfo{ServerID: 1, Address: "worker", LeaseID: 5})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := p.WaitForRoute(ctx, 1)
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, p.Lost(2))
	p.BeginSessions(1, map[int64]*Session{1: worker})
	p.FinishSessions()
	require.True(t, p.Lost(2))
	_, err = p.WaitForRoute(t.Context(), 2)
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	first, err := p.WaitForRoute(t.Context(), 1)
	require.NoError(t, err)

	// The reliable syncer can observe loss while the publisher is in a
	// source callback. It must not wait for the writer's mutex.
	p.mu.Lock()
	lost := make(chan bool, 1)
	go func() { lost <- p.Lost(2) && !p.Lost(1) }()
	select {
	case ok := <-lost:
		p.mu.Unlock()
		require.True(t, ok)
	case <-time.After(time.Second):
		p.mu.Unlock()
		t.Fatal("local loss lookup waited for the source writer")
	}
	p.onGroups(map[string][]int64{"g": {1}}, nil)
	p.onGroups(map[string][]int64{"g": nil}, map[int64]bool{1: true})
	require.True(t, p.Lookup(1).Suspended)
	stopping := *worker
	stopping.Stopping = true
	p.BeginSessions(2, map[int64]*Session{1: &stopping})
	p.FinishSessions()
	same, err := p.WaitForRoute(t.Context(), 1)
	require.NoError(t, err)
	require.Same(t, first, same, "leaving a group, pausing and stopping preserve cleanup")
	require.NoError(t, first.Err())

	changes := p.Changes()
	ready := changes.WaitChan()
	p.Close()
	p.Close()
	select {
	case <-ready:
	default:
		t.Fatal("shutdown must wake the route waiters")
	}
	require.ErrorIs(t, first.Err(), context.Canceled)
	_, err = p.WaitForRoute(t.Context(), 1)
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	p.onNode(1, nil)
	p.onGroups(nil, map[int64]bool{1: false})
	p.BeginSessions(3, map[int64]*Session{1: nil})
	p.FinishSessions()
	require.EqualValues(t, 2, p.Lookup(1).Revision)
	require.True(t, p.Lookup(1).Suspended)
	stop := p.RegisterNodeListener(func(int64, *api.NodeInfo) { t.Error("closed publisher replayed an old route") })
	stop()
}
