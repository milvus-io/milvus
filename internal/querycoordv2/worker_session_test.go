package querycoordv2

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/blang/semver/v4"
	"github.com/bytedance/mockey"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/milvus-io/milvus/internal/json"
	"github.com/milvus-io/milvus/internal/querycoordv2/meta"
	qnmanager "github.com/milvus-io/milvus/internal/querynodev2/client/manager"
	kvfactory "github.com/milvus-io/milvus/internal/util/dependency/kv"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/internal/views/coord/balancer/api"
	"github.com/milvus-io/milvus/internal/views/coord/nodeview"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func (s *workerTestServer) alive(id int64) bool {
	node := s.cache.GetNode(id)
	return node != nil && node.Info().Alive
}

func TestWorkerSessionBufferedEvents(t *testing.T) {
	old := createTestSession(10, "worker", false)
	for _, kind := range []sessionutil.SessionEventType{sessionutil.SessionAddEvent, sessionutil.SessionDelEvent, sessionutil.SessionUpdateEvent} {
		t.Run(kind.String(), func(t *testing.T) {
			s := newWorkerTestServer(t, nil, old)
			buffered := make(chan *sessionutil.SessionEvent, 1)
			buffered <- &sessionutil.SessionEvent{EventType: kind, Session: createTestSession(10, old.Address, kind == sessionutil.SessionUpdateEvent)}
			current := map[string]*sessionutil.Session{}
			if kind != sessionutil.SessionAddEvent {
				current["worker"] = old
			}
			s.applySessionBatch(sessionutil.SessionBatch{Revision: 12, Snapshot: current})
			s.applySessionBatch(sessionutil.SessionBatch{Revision: 11, Events: []sessionutil.SessionEvent{*<-buffered}})
			if kind == sessionutil.SessionAddEvent {
				assert.Nil(t, s.nodeMgr.Get(10))
				assert.Empty(t, s.meta.GetResourceGroupByNodeID(10))
				assert.Empty(t, s.candidates(meta.DefaultResourceGroupName))
				assert.False(t, s.alive(10))
				return
			}
			require.NotNil(t, s.nodeMgr.Get(10))
			assert.False(t, s.nodeMgr.Get(10).IsStoppingState())
			assert.Equal(t, meta.DefaultResourceGroupName, s.meta.GetResourceGroupByNodeID(10))
			assert.Equal(t, []int64{10}, s.candidates(meta.DefaultResourceGroupName))
		})
	}
}

func TestWorkerSessionResolverInterleaving(t *testing.T) {
	old := createTestSession(10, "old", true)
	replacement := createTestSession(20, "target", false)
	t.Run("initial list excludes replayed worker", func(t *testing.T) {
		s := newWorkerTestServer(t, []*querypb.ResourceGroup{{Name: "rg", Config: workerGroupConfig(1, "")}}, old, replacement)
		p := s.newPlacement(t, 10, 0)
		assert.False(t, s.alive(10))
		s.listTestNodes(map[string]*sessionutil.Session{"current": replacement})
		assert.False(t, s.alive(10))
		require.Equal(t, []int64{20}, s.candidates("rg"))
		p.reconcile(t)
		stats := p.registry.Get(p.id).Stats()
		require.Equal(t, []int64{10}, stats.UpNodes)
		require.Equal(t, []int64{20}, stats.PreparingNodes)
		preparing := receiveReadinessSync(t, p.syncs, qviews.QueryViewStatePreparing)
		require.EqualValues(t, 2, preparing.View.PreparationPriority())
	})
	t.Run("down before resolver replay", func(t *testing.T) {
		s := newWorkerTestServer(t, nil)
		s.listTestNodes(map[string]*sessionutil.Session{"worker": replacement})
		s.applyTestEvent(&sessionutil.SessionEvent{EventType: sessionutil.SessionDelEvent, Session: replacement})
		for range 2 {
			s.onNode(20, &qnmanager.NodeInfo{ServerID: 20, Address: replacement.Address})
			assert.False(t, s.alive(20))
			s.onNode(20, nil)
		}
	})
	t.Run("same address winner disappears first", func(t *testing.T) {
		older := createTestSession(10, replacement.Address, false)
		s := newWorkerTestServer(t, nil, older, replacement)
		s.listTestNodes(map[string]*sessionutil.Session{"older": older, "newer": replacement})
		s.applyTestEvent(&sessionutil.SessionEvent{EventType: sessionutil.SessionDelEvent, Session: replacement})
		s.listTestNodes(map[string]*sessionutil.Session{"older": older})
		s.applyTestEvent(&sessionutil.SessionEvent{EventType: sessionutil.SessionAddEvent, Session: older})
		s.onNode(10, nil)
		s.onNode(10, &qnmanager.NodeInfo{ServerID: 10, Address: older.Address})
		assert.Nil(t, s.nodeMgr.Get(10))
		assert.Empty(t, s.meta.GetResourceGroupByNodeID(10))
		assert.Empty(t, s.candidates(meta.DefaultResourceGroupName))
		assert.False(t, s.alive(10))
	})
}

// Read real etcd transactions through sessionutil. Resolver replay is held
// ahead of QC by registering it after the transaction and before draining QC.
func TestWorkerSessionEtcdTransactions(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	client, _ := kvfactory.GetEtcdAndPath()
	setting := &paramtable.Get().EtcdCfg.MetaSubPath
	previous := setting.SwapTempValue("session-order-" + uuid.NewString())
	defer setting.SwapTempValue(previous)
	root := paramtable.Get().EtcdCfg.MetaRootPath.GetValue()
	prefix := sessionutil.GetSessionPrefixByRole(typeutil.QueryNodeRole)
	require.Equal(t, root+"/session/querynode", prefix)
	s := newWorkerTestCatalog(t, nil)
	batches, stop, err := sessionutil.WatchServiceBatches(ctx, client, root, typeutil.QueryNodeRole)
	require.NoError(t, err)
	defer stop()
	take := func() sessionutil.SessionBatch {
		t.Helper()
		select {
		case batch, ok := <-batches:
			require.True(t, ok)
			return batch
		case <-ctx.Done():
			t.Fatal("session watch did not deliver the committed transaction")
			return sessionutil.SessionBatch{}
		}
	}
	put := func(id int64, addr string, stopping bool) (clientv3.Op, clientv3.LeaseID) {
		t.Helper()
		lease, err := client.Grant(ctx, 30)
		require.NoError(t, err)
		node := createTestSession(id, addr, stopping)
		node.LeaseID = &lease.ID
		node.ServerLabels = map[string]string{"zone": "east"}
		value, err := json.Marshal(node)
		require.NoError(t, err)
		return clientv3.OpPut(fmt.Sprintf("%s-%d", prefix, id), string(value), clientv3.WithLease(lease.ID)), lease.ID
	}
	older, oldLease := put(10, "127.0.0.1:0", false)
	newer, newLease := put(20, "127.0.0.1:0", false)
	third, thirdLease := put(30, "localhost:0", true)
	defer client.Revoke(context.Background(), thirdLease)
	txn, err := client.Txn(ctx).Then(older, newer, third).Commit()
	require.NoError(t, err)
	manager := qnmanager.NewManagerClient(client)
	defer manager.Close()
	publisher, err := nodeview.NewQueryNodePublisher(ctx, manager, s.meta.ResourceManager)
	require.NoError(t, err)
	defer publisher.Close()
	defer s.cache.Close()
	defer publisher.RegisterNodeListener(s.cache.PublishNode)()
	s.qviewsRuntime = &qviewsRuntime{nodePublisher: publisher, balanceCache: s.cache}
	require.False(t, publisher.Lookup(10).Lost())
	require.False(t, s.alive(10))
	first := take()
	require.NotNil(t, first.Snapshot)
	require.Empty(t, first.Snapshot)
	s.applySessionBatch(first)
	require.True(t, publisher.Lookup(10).Lost())
	changes := take()
	require.Equal(t, txn.Header.Revision, changes.Revision)
	require.Len(t, changes.Events, 3)
	s.applySessionBatch(changes)
	require.Nil(t, s.nodeMgr.Get(10))
	require.Empty(t, s.meta.GetResourceGroupByNodeID(10))
	require.Equal(t, meta.DefaultResourceGroupName, s.meta.GetResourceGroupByNodeID(20))
	require.Equal(t, []int64{20}, s.candidates(meta.DefaultResourceGroupName))
	require.True(t, s.nodeMgr.Get(30).IsStoppingState())
	require.True(t, s.cache.GetNode(30).Info().Stopping)
	require.True(t, s.alive(30))
	old := publisher.Lookup(10)
	require.False(t, old.Lost())
	require.True(t, old.Session.Superseded)
	require.EqualValues(t, oldLease, old.Session.LeaseID)
	require.False(t, old.Routable)

	_, err = client.Revoke(ctx, newLease)
	require.NoError(t, err)
	s.applySessionBatch(take())
	require.True(t, publisher.Lookup(20).Lost())
	stop()
	batches, stop, err = sessionutil.WatchServiceBatches(ctx, client, root, typeutil.QueryNodeRole)
	require.NoError(t, err)
	defer stop()
	relist := take()
	require.Len(t, relist.Snapshot, 2)
	s.applySessionBatch(relist)
	require.Nil(t, s.nodeMgr.Get(10))
	require.Empty(t, s.meta.GetResourceGroupByNodeID(10))
	require.Empty(t, s.candidates(meta.DefaultResourceGroupName))
	require.False(t, s.alive(10))
	require.Greater(t, publisher.Lookup(10).Revision, old.Revision)
	require.Equal(t, old.Generation, publisher.Lookup(10).Generation)
	require.False(t, publisher.Lookup(10).Lost())
	_, err = client.Revoke(ctx, oldLease)
	require.NoError(t, err)
	s.applySessionBatch(take())
	require.True(t, publisher.Lookup(10).Lost())
	require.NotContains(t, s.nodeSessions.byID, int64(10))
	require.True(t, old.Session.Superseded, "an earlier read remains immutable")
}

func TestWorkerSessionIdentityAndGeneration(t *testing.T) {
	lease := clientv3.LeaseID(1)
	worker := createTestSession(10, "worker", false)
	worker.LeaseID = &lease
	worker.ServerLabels = map[string]string{"zone": "east"}
	s := newWorkerTestServer(t, nil, worker)
	publisher := s.qviewsRuntime.nodePublisher
	lookup := func() nodeview.Instance { return publisher.Lookup(10) }
	require.Zero(t, lookup().Revision)
	require.False(t, lookup().Lost())
	s.listTestNodes(map[string]*sessionutil.Session{"worker": worker})
	original := lookup()
	require.NotZero(t, original.Generation)
	require.Equal(t, meta.DefaultResourceGroupName, original.ResourceGroup)
	require.True(t, original.Routable)
	original.Session.Labels["zone"] = "mutated"
	require.Equal(t, "east", lookup().Session.Labels["zone"])
	s.listTestNodes(map[string]*sessionutil.Session{"worker": worker})
	s.applyTestEvent(&sessionutil.SessionEvent{EventType: sessionutil.SessionAddEvent, Session: worker})
	s.applyTestEvent(&sessionutil.SessionEvent{EventType: sessionutil.SessionAddEvent, Session: createTestSession(11, "other", false)})
	require.Greater(t, lookup().Revision, original.Revision)
	require.Equal(t, original.Generation, lookup().Generation)
	stale := &qnmanager.NodeInfo{ServerID: 10, Address: worker.Address, LeaseID: 1, Stopping: true, ServerLabels: map[string]string{sessionutil.LabelResourceGroup: "wrong"}}
	s.onNode(10, stale)
	require.Equal(t, original.Generation, lookup().Generation)
	require.False(t, s.cache.GetNode(10).Info().Stopping)
	for _, route := range []*qnmanager.NodeInfo{nil, {ServerID: 10, Address: "other", LeaseID: 1}, {ServerID: 10, Address: worker.Address, LeaseID: 2}, {ServerID: 11, Address: worker.Address, LeaseID: 1}} {
		s.onNode(10, route)
		require.False(t, s.alive(10))
		require.False(t, lookup().Lost())
		require.Empty(t, s.candidates(meta.DefaultResourceGroupName))
		s.onNode(10, stale)
		require.True(t, s.alive(10))
	}
	require.Greater(t, lookup().Generation, original.Generation)
	s.suspend(t, 10)
	suspended := lookup()
	require.True(t, suspended.Suspended)
	require.True(t, suspended.Routable)
	require.Empty(t, suspended.ResourceGroup)
	lease = 2
	s.listTestNodes(map[string]*sessionutil.Session{"worker": worker})
	require.False(t, lookup().Suspended)
	require.False(t, s.meta.IsNodeSuspended(10))
	require.False(t, s.alive(10), "the previous registration's route cannot serve the new lease")
	require.Greater(t, lookup().Generation, suspended.Generation)
	s.onNode(10, &qnmanager.NodeInfo{ServerID: 10, Address: worker.Address, LeaseID: 2})
	require.Equal(t, []int64{10}, s.candidates(meta.DefaultResourceGroupName))
	worker.Address = "moved"
	s.applyTestEvent(&sessionutil.SessionEvent{EventType: sessionutil.SessionAddEvent, Session: worker})
	require.False(t, s.alive(10))
	require.Equal(t, "moved", s.nodeMgr.Get(10).Addr())
	s.onNode(10, &qnmanager.NodeInfo{ServerID: 10, Address: "moved", LeaseID: 2})
	require.True(t, s.alive(10))
	require.EqualValues(t, 1, original.Session.LeaseID)
	require.Equal(t, "worker", original.Session.Address)
}

func TestWorkerSessionReplacementBatch(t *testing.T) {
	old := createTestSession(10, "same", false)
	s := newWorkerTestServer(t, nil, old)
	s.listTestNodes(map[string]*sessionutil.Session{"old": old})
	p := s.qviewsRuntime.nodePublisher
	// Observe the one-way Worker stream without reading back under its lock.
	live := make(map[int64]bool)
	defer p.RegisterNodeListener(func(id int64, info *api.NodeInfo) {
		if info == nil {
			delete(live, id)
		} else {
			live[id] = info.Alive
		}
		assert.LessOrEqual(t, len(live), 1, "the same address cannot serve both instances during handover")
	})()
	for i := range 8 {
		node := createTestSession(old.ServerID+1, old.Address, false)
		s.onNode(node.ServerID, &qnmanager.NodeInfo{ServerID: node.ServerID, Address: node.Address})
		// Exercise both key orders. Alternate between an actual deletion
		// and the old registration remaining in etcd after replacement.
		remove := i%2 == 0
		prev := sessionutil.SessionEvent{EventType: sessionutil.SessionAddEvent, Session: old}
		if remove {
			prev.EventType = sessionutil.SessionDelEvent
		}
		events := []sessionutil.SessionEvent{{EventType: sessionutil.SessionAddEvent, Session: node}, prev}
		if i%4 >= 2 {
			events[0], events[1] = events[1], events[0]
		}
		s.applySessionBatch(sessionutil.SessionBatch{Revision: int64(i + 2), Events: events})
		require.Equal(t, remove, p.Lookup(old.ServerID).Lost())
		require.Nil(t, s.nodeMgr.Get(old.ServerID))
		require.Empty(t, s.meta.GetResourceGroupByNodeID(old.ServerID))
		require.Equal(t, []int64{node.ServerID}, s.candidates(meta.DefaultResourceGroupName))
		old = node
	}
}

func TestWorkerSessionColdReplacementReclaimsSlot(t *testing.T) {
	old := createTestSession(10, "worker", false)
	current := createTestSession(20, "worker", false)
	s := newWorkerTestServer(t, []*querypb.ResourceGroup{{
		Name: "rg", Nodes: []int64{10}, Config: workerGroupConfig(1, ""),
	}}, old, current)
	s.listTestNodes(map[string]*sessionutil.Session{"old": old, "new": current})
	require.Nil(t, s.nodeMgr.Get(10))
	require.True(t, s.qviewsRuntime.nodePublisher.Lookup(10).Session.Superseded)
	require.Empty(t, s.meta.GetResourceGroupByNodeID(10))
	require.Equal(t, "rg", s.meta.GetResourceGroupByNodeID(20))
	require.Equal(t, []int64{20}, s.candidates("rg"))
	require.Empty(t, s.candidates(meta.DefaultResourceGroupName))
}

func TestWorkerSessionManagementVisibility(t *testing.T) {
	nodes := make(map[string]*sessionutil.Session)
	var routes []*sessionutil.Session
	for id, kind := range []string{"legacy", "role", sessionutil.LabelStreamingNodeEmbeddedQueryNode, sessionutil.LegacyLabelStreamingNodeEmbeddedQueryNode, "worker"} {
		node := createTestSession(int64(id+1), kind, false)
		switch kind {
		case "legacy":
			node.Version = semver.MustParse("2.5.9")
		case "role":
			node.ServerName = typeutil.StreamingNodeRole
		case "worker":
			node.Version = semver.MustParse("2.6.0-dev")
		default:
			node.ServerLabels = map[string]string{kind: "1"}
		}
		nodes[kind] = node
		routes = append(routes, node)
	}
	s := newWorkerTestServer(t, nil, routes...)
	s.listTestNodes(nodes)
	list, err := s.ListQueryNode(t.Context(), &querypb.ListQueryNodeRequest{})
	require.NoError(t, err)
	require.Len(t, list.GetNodeInfos(), len(nodes))
	for kind, raw := range nodes {
		id := raw.ServerID
		info := s.qviewsRuntime.nodePublisher.Lookup(id)
		require.NotNil(t, s.nodeMgr.Get(id))
		require.Equal(t, raw.ServerName, info.Session.Role)
		require.Equal(t, raw.Version, info.Session.Version)
		require.Equal(t, raw.ServerLabels, info.Session.Labels)
		require.Equal(t, kind == "worker", info.Session.Worker)
		require.Equal(t, kind == "worker", s.alive(id))
	}
	require.Equal(t, []int64{5}, s.candidates(meta.DefaultResourceGroupName))
}

func TestWorkerSessionFilterChangeDuringResolverReplay(t *testing.T) {
	worker := createTestSession(10, "worker", false)
	worker.ServerLabels = map[string]string{"zone": "east"}
	s := newWorkerTestServer(t, []*querypb.ResourceGroup{{Name: "rg", Config: workerGroupConfig(1, "east")}}, worker)
	s.listTestNodes(map[string]*sessionutil.Session{"worker": worker})
	p := s.qviewsRuntime.nodePublisher
	initial := p.Lookup(10)
	require.Equal(t, []int64{10}, s.candidates("rg"))

	// Hold the actual RM update between installation of the QC facts and
	// re-evaluation of the ordinary filter. A resolver refresh can run here.
	entered := make(chan struct{})
	release := make(chan struct{})
	done := make(chan struct{})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	var handle func(*meta.ResourceManager, context.Context, int64)
	patch := mockey.Mock((*meta.ResourceManager).HandleNodeUp).Origin(&handle).To(func(rm *meta.ResourceManager, c context.Context, id int64) {
		close(entered)
		select {
		case <-release:
		case <-ctx.Done():
		}
		handle(rm, c, id)
	}).Build()
	defer patch.UnPatch()
	defer func() { cancel(); <-done }()
	worker.ServerLabels["zone"] = "west"
	go func() {
		defer close(done)
		s.applyTestEvent(&sessionutil.SessionEvent{EventType: sessionutil.SessionAddEvent, Session: worker})
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("QC never reached RM re-evaluation")
	}
	require.Equal(t, "west", s.nodeMgr.Get(10).Labels()["zone"])
	require.Equal(t, "rg", s.meta.GetResourceGroupByNodeID(10))
	s.onNode(10, &qnmanager.NodeInfo{ServerID: 10, Address: worker.Address, Stopping: true, ServerLabels: map[string]string{"zone": "east"}})
	require.Empty(t, s.candidates("rg"))
	require.True(t, s.alive(10))
	require.False(t, s.cache.GetNode(10).Info().Stopping)
	close(release)
	<-done
	require.NoError(t, ctx.Err())
	require.Empty(t, s.candidates("rg"))
	require.Greater(t, p.Lookup(10).Generation, initial.Generation)
	require.Equal(t, "east", initial.Session.Labels["zone"])
	require.Equal(t, "west", p.Lookup(10).Session.Labels["zone"])
}

func TestWorkerSessionRelistSupersedesBufferedAdd(t *testing.T) {
	older := createTestSession(10, "same", false)
	newer := createTestSession(20, "same", false)
	s := newWorkerTestServer(t, nil, older, newer)
	p := s.qviewsRuntime.nodePublisher
	s.applySessionBatch(sessionutil.SessionBatch{Revision: 5, Snapshot: map[string]*sessionutil.Session{"old": older}})
	s.suspend(t, 10)
	stopping := createTestSession(10, "same", true)
	s.applySessionBatch(sessionutil.SessionBatch{Revision: 8, Snapshot: map[string]*sessionutil.Session{"old": stopping}})
	stale := sessionutil.SessionEvent{EventType: sessionutil.SessionAddEvent, Session: older}
	for _, rev := range []int64{7, 8} {
		s.applySessionBatch(sessionutil.SessionBatch{Revision: rev, Events: []sessionutil.SessionEvent{stale}})
	}
	require.True(t, s.nodeMgr.Get(10).IsStoppingState())
	require.True(t, p.Lookup(10).Suspended)
	require.True(t, s.alive(10))
	require.True(t, s.cache.GetNode(10).Info().Stopping)
	s.applyTestEvent(&sessionutil.SessionEvent{EventType: sessionutil.SessionAddEvent, Session: newer})
	require.False(t, p.Lookup(10).Lost())
	require.True(t, p.Lookup(10).Session.Superseded)
	require.False(t, p.Lookup(10).Suspended)
	require.False(t, s.alive(10))
	require.True(t, s.alive(20))
	// A late whole list cannot roll the consumer back either.
	s.applySessionBatch(sessionutil.SessionBatch{Revision: 6, Snapshot: map[string]*sessionutil.Session{}})
	require.EqualValues(t, 9, p.Lookup(10).Revision)
	require.Equal(t, []int64{20}, s.candidates(meta.DefaultResourceGroupName))
	s.listTestNodes(map[string]*sessionutil.Session{"new": newer})
	require.True(t, p.Lookup(10).Lost())
	require.NotContains(t, s.nodeSessions.byID, int64(10))
	require.Nil(t, s.nodeMgr.Get(10))
	require.Equal(t, []int64{20}, s.candidates(meta.DefaultResourceGroupName))
}
