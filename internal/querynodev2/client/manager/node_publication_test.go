package manager

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/util/sessionutil"
	streamingresolver "github.com/milvus-io/milvus/internal/util/streamingutil/service/resolver"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestQueryNodePublicationReplayAndUpdates(t *testing.T) {
	updates := make(chan streamingresolver.VersionedState)
	applied := make(chan struct{})
	patch := mockey.Mock((*fakeResolver).Watch).To(func(_ *fakeResolver, ctx context.Context, cb func(streamingresolver.VersionedState) error) error {
		for {
			select {
			case state := <-updates:
				if err := cb(state); err != nil {
					return err
				}
				applied <- struct{}{}
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}).Build()
	defer patch.UnPatch()
	m := &managerClientImpl{lifetime: typeutil.NewLifetime(), stopped: make(chan struct{}), rb: &fakeResolverBuilder{resolver: &fakeResolver{}}, service: &fakeViewSyncService{}}
	defer m.Close()
	// Cancellation before discovery must not publish an empty ready snapshot.
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := m.RegisterQueryNodeListener(canceled, func(*NodeSnapshot) { t.Error("unexpected replay") })
	require.ErrorIs(t, err, context.Canceled)
	publish := func(version int64, sessions map[int64]queryNodeSessionInfo) {
		updates <- newQueryNodeVersionedState(version, sessions)
		<-applied
	}
	publish(1, nil)
	var events []*NodeSnapshot
	stop, err := m.RegisterQueryNodeListener(t.Context(), func(snapshot *NodeSnapshot) { events = append(events, snapshot) })
	require.NoError(t, err)
	require.Equal(t, []*NodeSnapshot{{Version: typeutil.VersionInt64(1), Nodes: map[int64]*NodeInfo{}}}, events)
	labels := map[string]string{sessionutil.LabelResourceGroup: "rg"}
	publish(2, map[int64]queryNodeSessionInfo{10: {hostName: "qn", version: "3.0", labels: labels}, 20: {}})
	labels[sessionutil.LabelResourceGroup] = "mutated"
	require.Len(t, events, 2)
	first := events[1]
	require.Len(t, first.Nodes, 2)
	require.Equal(t, &NodeInfo{ServerID: 10, Address: "localhost:10", HostName: "qn", Version: "3.0", ServerLabels: map[string]string{sessionutil.LabelResourceGroup: "rg"}}, first.Nodes[10])
	publish(3, map[int64]queryNodeSessionInfo{10: {stopping: true}, 30: {}})
	require.Len(t, events, 3)
	require.True(t, events[2].Nodes[10].Stopping)
	require.NotContains(t, events[2].Nodes, int64(20))
	require.Contains(t, events[2].Nodes, int64(30))
	require.False(t, first.Nodes[10].Stopping)
	require.Contains(t, first.Nodes, int64(20))
	publish(5, map[int64]queryNodeSessionInfo{10: {stopping: true}, 30: {}})
	publish(4, nil)
	require.Len(t, events, 3, "identical and stale revisions must not republish")
	var baseline *NodeSnapshot
	detach, err := m.RegisterQueryNodeListener(t.Context(), func(s *NodeSnapshot) { baseline = s })
	require.NoError(t, err)
	detach()
	require.Equal(t, typeutil.VersionInt64(5), baseline.Version)
	require.Equal(t, events[2].Nodes, baseline.Nodes)
	publish(6, map[int64]queryNodeSessionInfo{10: {stopping: true, hostName: "new"}, 30: {}})
	publish(7, map[int64]queryNodeSessionInfo{10: {stopping: true, hostName: "new", version: "3.1"}, 30: {}})
	publish(8, nil)
	require.Len(t, events, 6)
	require.Empty(t, events[5].Nodes)
	stop()
	publish(9, map[int64]queryNodeSessionInfo{20: {}})
	require.Len(t, events, 6)
}

func TestQueryNodePublicationWaitsForInitialDiscovery(t *testing.T) {
	entered := make(chan struct{})
	patch := mockey.Mock((*fakeResolver).Watch).To(func(_ *fakeResolver, ctx context.Context, _ func(streamingresolver.VersionedState) error) error {
		close(entered)
		<-ctx.Done()
		return ctx.Err()
	}).Build()
	defer patch.UnPatch()
	m := &managerClientImpl{lifetime: typeutil.NewLifetime(), stopped: make(chan struct{}), rb: &fakeResolverBuilder{resolver: &fakeResolver{}}, service: &fakeViewSyncService{}}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := m.RegisterQueryNodeListener(ctx, func(*NodeSnapshot) { t.Error("uninitialized discovery") })
		done <- err
	}()
	<-entered
	select {
	case err := <-done:
		t.Fatalf("registration returned before discovery: %v", err)
	default:
	}
	m.Close()
	_, closedErr := m.RegisterQueryNodeListener(t.Context(), func(*NodeSnapshot) { t.Error("closed manager replayed discovery") })
	require.Error(t, closedErr)
	select {
	case err := <-done:
		require.Error(t, err)
	case <-time.After(time.Second):
		t.Fatal("registration did not stop")
	}
}

func TestGetAllQueryNodesDiscoveryFailure(t *testing.T) {
	defer mockey.Mock((*fakeResolver).GetLatestState).Return(streamingresolver.VersionedState{}, context.Canceled).Build().UnPatch()
	m := &managerClientImpl{lifetime: typeutil.NewLifetime(), rb: &fakeResolverBuilder{resolver: &fakeResolver{}}}
	nodes, err := m.GetAllQueryNodes(t.Context())
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, nodes)
}
