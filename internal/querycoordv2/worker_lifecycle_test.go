package querycoordv2

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/rgpb"
	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	"github.com/milvus-io/milvus/internal/metastore/kv/querycoord"
	"github.com/milvus-io/milvus/internal/querycoordv2/meta"
	"github.com/milvus-io/milvus/internal/querycoordv2/session"
	qnmanager "github.com/milvus-io/milvus/internal/querynodev2/client/manager"
	kvfactory "github.com/milvus-io/milvus/internal/util/dependency/kv"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/internal/views/coord/balancer/api"
	"github.com/milvus-io/milvus/internal/views/coord/balancer/cache"
	"github.com/milvus-io/milvus/internal/views/coord/nodeview"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
)

type workerTestServer struct {
	*Server
	cache  *cache.Cache
	onNode func(int64, *qnmanager.NodeInfo)
}

// Follow startup ordering: recover the catalog, subscribe to RM and discovery,
// then let QueryCoord install the sessions in its initially empty NodeManager.
func newWorkerTestServer(t *testing.T, groups []*querypb.ResourceGroup, nodes ...*sessionutil.Session) *workerTestServer {
	t.Helper()
	s := newWorkerTestCatalog(t, groups)
	s.qviewsRuntime = &qviewsRuntime{nodePublisher: s.subscribeWorkers(t, nodes...), balanceCache: s.cache}
	return s
}

func newWorkerTestCatalog(t *testing.T, groups []*querypb.ResourceGroup) *workerTestServer {
	t.Helper()
	client, root := kvfactory.GetEtcdAndPath()
	kv := etcdkv.NewEtcdKV(client, root+"/worker-"+uuid.NewString())
	t.Cleanup(func() { require.NoError(t, kv.RemoveWithPrefix(context.Background(), "")) })
	s := &workerTestServer{Server: &Server{ctx: t.Context(), nodeMgr: session.NewNodeManager()}, cache: cache.New(nil)}
	s.metricsCacheManager = metricsinfo.NewMetricsCacheManager()
	s.UpdateStateCode(commonpb.StateCode_Healthy)
	s.store = querycoord.NewCatalog(kv)
	if len(groups) > 0 {
		require.NoError(t, s.store.SaveResourceGroup(t.Context(), groups...))
	}
	rm := meta.NewResourceManager(s.store, s.nodeMgr)
	s.meta = &meta.Meta{ResourceManager: rm}
	require.NoError(t, rm.Recover(t.Context()))
	return s
}

func (s *workerTestServer) subscribeWorkers(t *testing.T, nodes ...*sessionutil.Session) *nodeview.QueryNodePublisher {
	t.Helper()
	replay := mockey.Mock((*fakeRuntimeQueryNodeClient).RegisterQueryNodeListener).To(
		func(_ *fakeRuntimeQueryNodeClient, _ context.Context, listener func(int64, *qnmanager.NodeInfo)) (func(), error) {
			s.onNode = listener
			for _, node := range nodes {
				listener(node.ServerID, &qnmanager.NodeInfo{ServerID: node.ServerID, Address: node.Address, LeaseID: node.GetLeaseID(), ServerLabels: node.ServerLabels, Stopping: node.Stopping})
			}
			return func() {}, nil
		}).Build()
	defer replay.UnPatch()
	publisher, err := nodeview.NewQueryNodePublisher(t.Context(), &fakeRuntimeQueryNodeClient{}, s.meta.ResourceManager)
	require.NoError(t, err)
	t.Cleanup(publisher.Close)
	t.Cleanup(s.cache.Close)
	t.Cleanup(publisher.RegisterNodeListener(s.cache.PublishNode))
	return publisher
}

func (s *workerTestServer) candidates(group string) []int64 {
	var nodes []int64
	if rg := s.cache.GetResourceGroup(group); rg != nil {
		rg.RangeNodes(func(id int64) bool {
			nodes = append(nodes, id)
			return true
		})
	}
	return nodes
}

func workerGroupConfig(size int32, zone string) *rgpb.ResourceGroupConfig {
	cfg := meta.NewResourceGroupConfig(size, size)
	if zone != "" {
		cfg.NodeFilter = &rgpb.ResourceGroupNodeFilter{NodeLabels: []*commonpb.KeyValuePair{{Key: "zone", Value: zone}}}
	}
	return cfg
}

func (s *workerTestServer) suspend(t *testing.T, id int64) {
	t.Helper()
	require.NoError(t, merr.CheckRPCCall(s.SuspendNode(t.Context(), &querypb.SuspendNodeRequest{NodeID: id})))
}

func (s *workerTestServer) resume(t *testing.T, id int64) {
	t.Helper()
	require.NoError(t, merr.CheckRPCCall(s.ResumeNode(t.Context(), &querypb.ResumeNodeRequest{NodeID: id})))
}

func TestWorkerFilteredMembershipRecovery(t *testing.T) {
	for _, tc := range []struct {
		name     string
		zone     string
		stopping bool
		want     []int64
	}{
		{"match", "east", false, []int64{10}},
		{"mismatch", "west", false, nil},
		{"stopping", "east", true, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			node := createTestSession(10, "worker", tc.stopping)
			node.ServerLabels = map[string]string{"zone": tc.zone}
			s := newWorkerTestServer(t, []*querypb.ResourceGroup{{Name: "rg", Nodes: []int64{10}, Config: workerGroupConfig(1, "east")}}, node)
			require.Empty(t, s.candidates("rg"))
			placement := s.newPlacement(t, 0, 0)
			id, registry, controller := placement.id, placement.registry, placement.controller
			if !tc.stopping {
				save := mockey.Mock(querycoord.Catalog.SaveResourceGroup).Return(merr.ErrServiceUnavailable).Build()
				defer save.UnPatch()
				defer func() { require.Zero(t, save.Times(), "unchanged physical membership requires no write") }()
			}
			// Only the relist can enqueue work. No later write or full scan.
			s.listTestNodes(map[string]*sessionutil.Session{"worker": node})
			require.ElementsMatch(t, tc.want, s.meta.GetResourceGroup(ctx, "rg").GetNodes())
			assert.ElementsMatch(t, tc.want, s.candidates("rg"))
			require.NoError(t, controller.Reconcile(ctx))
			if len(tc.want) == 0 {
				require.Nil(t, registry.Get(id))
				return
			}
			pl, err := controller.Placement(ctx, 1)
			require.NoError(t, err)
			require.Equal(t, tc.want, pl.Nodes[id.ReplicaID])
			require.NotNil(t, registry.Get(id))
			stats := registry.Get(id).Stats()
			require.NotNil(t, stats.PreparingVersion)
			require.Equal(t, int64(10), stats.PreparingPlacement.Assignments[101])
		})
	}
}

func TestWorkerDefaultGroupFallback(t *testing.T) {
	ctx := t.Context()
	node := createTestSession(10, "worker", false)
	node.ServerLabels = map[string]string{"zone": "west"}
	dedicated := createTestSession(20, "dedicated", false)
	dedicated.ServerLabels = map[string]string{"zone": "west", sessionutil.LabelResourceGroup: "rg"}
	s := newWorkerTestServer(t, []*querypb.ResourceGroup{
		{Name: meta.DefaultResourceGroupName, Config: workerGroupConfig(2, "east")},
		{Name: "rg", Config: workerGroupConfig(1, "east")},
	}, node, dedicated)
	s.listTestNodes(map[string]*sessionutil.Session{"worker": node, "dedicated": dedicated})
	require.Equal(t, []int64{10}, s.candidates(meta.DefaultResourceGroupName))
	fallback := s.meta.GetResourceGroup(ctx, meta.DefaultResourceGroupName)
	require.True(t, fallback.AcceptNode(10))
	require.False(t, fallback.AcceptNode(20), "fallback must respect a dedicated group")
	require.Equal(t, []int64{10}, fallback.GetNodes())
	require.Empty(t, s.meta.GetResourceGroupByNodeID(20))
	require.Empty(t, s.candidates("rg"))
	require.Equal(t, 1, s.meta.CheckIncomingNodeNum(ctx))
	s.suspend(t, 10)
	s.meta.AssignPendingIncomingNode(ctx)
	require.Empty(t, s.candidates(meta.DefaultResourceGroupName))
	s.resume(t, 10)
	require.Equal(t, []int64{10}, s.candidates(meta.DefaultResourceGroupName))
}

func (suite *ServiceSuite) TestDropFilteredWorkerGroup() {
	t := suite.T()
	ctx := t.Context()
	s := &workerTestServer{Server: suite.server, cache: cache.New(nil)}
	node := createTestSession(500, "worker", false)
	node.ServerLabels = map[string]string{"zone": "east"}
	previous := s.qviewsRuntime.nodePublisher
	s.qviewsRuntime.nodePublisher = s.subscribeWorkers(t, node)
	defer func() { s.qviewsRuntime.nodePublisher = previous }()
	create := &milvuspb.CreateResourceGroupRequest{ResourceGroup: "filtered", Config: workerGroupConfig(1, "east")}
	require.NoError(t, merr.CheckRPCCall(s.CreateResourceGroup(ctx, create)))
	s.applyTestEvent(&sessionutil.SessionEvent{EventType: sessionutil.SessionAddEvent, Session: node})
	require.Equal(t, []int64{500}, s.candidates("filtered"))
	fallback := workerGroupConfig(0, "west")
	fallback.Limits.NodeNum = 100
	require.NoError(t, merr.CheckRPCCall(s.UpdateResourceGroups(ctx, &querypb.UpdateResourceGroupsRequest{
		ResourceGroups: map[string]*rgpb.ResourceGroupConfig{
			"filtered": workerGroupConfig(0, "west"), meta.DefaultResourceGroupName: fallback,
		},
	})))
	require.Empty(t, s.candidates("filtered"))
	require.Equal(t, []int64{500}, s.meta.GetResourceGroup(ctx, "filtered").GetAllNodes())
	drop := &milvuspb.DropResourceGroupRequest{ResourceGroup: "filtered"}
	t.Run("evacuation failure", func(t *testing.T) {
		fail := mockey.Mock(querycoord.Catalog.SaveResourceGroup).Return(merr.ErrServiceUnavailable).Build()
		defer fail.UnPatch()
		require.ErrorIs(t, merr.CheckRPCCall(s.DropResourceGroup(ctx, drop)), merr.ErrResourceGroupServiceUnAvailable)
		require.Equal(t, "filtered", s.meta.GetResourceGroupByNodeID(500))
		require.Equal(t, []int64{500}, s.meta.GetResourceGroup(ctx, "filtered").GetAllNodes())
		require.Empty(t, s.candidates("filtered"))
		require.Empty(t, s.candidates(meta.DefaultResourceGroupName))
	})
	require.NoError(t, merr.CheckRPCCall(s.DropResourceGroup(ctx, drop)))
	require.NoError(t, merr.CheckRPCCall(s.DropResourceGroup(ctx, drop)))
	require.False(t, s.meta.ContainResourceGroup(ctx, "filtered"))
	assert.Equal(t, meta.DefaultResourceGroupName, s.meta.GetResourceGroupByNodeID(500))
	assert.Contains(t, s.meta.GetResourceGroup(ctx, meta.DefaultResourceGroupName).GetAllNodes(), int64(500))
	assert.Equal(t, []int64{500}, s.candidates(meta.DefaultResourceGroupName))
	fresh := meta.NewResourceManager(s.store, s.nodeMgr)
	require.NoError(t, fresh.Recover(ctx))
	assert.Equal(t, meta.DefaultResourceGroupName, fresh.GetResourceGroupByNodeID(500))
	// Reusing the old name must not reveal a stale reverse mapping.
	require.NoError(t, merr.CheckRPCCall(s.CreateResourceGroup(ctx, create)))
	assert.Equal(t, meta.DefaultResourceGroupName, s.meta.GetResourceGroupByNodeID(500))
	require.Empty(t, s.candidates("filtered"))
}

func TestWorkerDropAckWithResidualMember(t *testing.T) {
	ctx := t.Context()
	node := createTestSession(10, "worker", false)
	node.ServerLabels = map[string]string{"zone": "east"}
	s := newWorkerTestServer(t, []*querypb.ResourceGroup{
		{Name: "gone", Nodes: []int64{10}, Config: workerGroupConfig(0, "west")},
	}, node)
	s.listTestNodes(map[string]*sessionutil.Session{"worker": node})
	require.Empty(t, s.candidates("gone"))
	t.Run("remove failure", func(t *testing.T) {
		fail := mockey.Mock(querycoord.Catalog.RemoveResourceGroup).Return(merr.ErrServiceUnavailable).Build()
		defer fail.UnPatch()
		require.Error(t, s.meta.DropResourceGroup(ctx, "gone"))
		require.Equal(t, "gone", s.meta.GetResourceGroupByNodeID(10))
		require.Zero(t, s.meta.CheckIncomingNodeNum(ctx))
	})
	// A replayed ACK can follow an older precheck that missed filtered members.
	require.NoError(t, s.meta.DropResourceGroup(ctx, "gone"))
	require.NoError(t, s.meta.DropResourceGroup(ctx, "gone"))
	require.Equal(t, 1, s.meta.CheckIncomingNodeNum(ctx))
	require.NoError(t, s.meta.AlterResourceGroups(ctx, map[string]*rgpb.ResourceGroupConfig{"gone": workerGroupConfig(0, "")}))
	require.Empty(t, s.meta.GetResourceGroupByNodeID(10))
	require.Empty(t, s.candidates("gone"))
	s.meta.AssignPendingIncomingNode(ctx)
	require.Equal(t, []int64{10}, s.candidates(meta.DefaultResourceGroupName))
}

func TestWorkerBatchSwap(t *testing.T) {
	for _, tc := range []struct{ src, dst string }{{"z_src", "a_dst"}, {"a_src", "z_dst"}} {
		t.Run(tc.src, func(t *testing.T) {
			ctx := t.Context()
			node := createTestSession(10, "worker", false)
			s := newWorkerTestServer(t, []*querypb.ResourceGroup{
				{Name: tc.src, Nodes: []int64{10}, Config: workerGroupConfig(1, "")},
				{Name: tc.dst, Config: workerGroupConfig(0, "")},
			}, node)
			s.listTestNodes(map[string]*sessionutil.Session{"worker": node})
			var published []string
			t.Cleanup(s.qviewsRuntime.nodePublisher.RegisterNodeListener(func(_ int64, info *api.NodeInfo) {
				if info != nil {
					published = append(published, info.ResourceGroup)
				}
			}))
			swap := map[string]*rgpb.ResourceGroupConfig{tc.src: workerGroupConfig(0, ""), tc.dst: workerGroupConfig(1, "")}
			t.Run("save failure", func(t *testing.T) {
				fail := mockey.Mock(querycoord.Catalog.SaveResourceGroup).Return(merr.ErrServiceUnavailable).Build()
				defer fail.UnPatch()
				require.Error(t, s.meta.AlterResourceGroups(ctx, swap))
				require.Equal(t, []string{tc.src}, published)
				require.Equal(t, tc.src, s.meta.GetResourceGroupByNodeID(10))
				require.Equal(t, []int64{10}, s.candidates(tc.src))
				require.Empty(t, s.meta.GetResourceGroup(ctx, tc.dst).GetAllNodes())
			})
			require.NoError(t, s.meta.AlterResourceGroups(ctx, swap))
			assert.Equal(t, []string{tc.src, tc.dst}, published)
			assert.Empty(t, s.meta.GetResourceGroup(ctx, tc.src).GetAllNodes())
			assert.Equal(t, []int64{10}, s.meta.GetResourceGroup(ctx, tc.dst).GetAllNodes())
			assert.Equal(t, tc.dst, s.meta.GetResourceGroupByNodeID(10))
			assert.Empty(t, s.candidates(tc.src))
			assert.Equal(t, []int64{10}, s.candidates(tc.dst))
			checkRecovery := func(want string) {
				fresh := meta.NewResourceManager(s.store, s.nodeMgr)
				require.NoError(t, fresh.Recover(ctx))
				assert.Equal(t, want, fresh.GetResourceGroupByNodeID(10))
			}
			checkRecovery(tc.dst)
			if tc.dst < tc.src {
				s.suspend(t, 10)
			} else {
				s.applyTestEvent(&sessionutil.SessionEvent{EventType: sessionutil.SessionDelEvent, Session: node})
			}
			assert.Empty(t, s.meta.GetResourceGroup(ctx, tc.dst).GetAllNodes())
			assert.Empty(t, s.candidates(tc.dst))
			checkRecovery("")
		})
	}
}

func TestWorkerSwapRequiresCompatibleRecipient(t *testing.T) {
	ctx := t.Context()
	node := createTestSession(10, "worker", false)
	node.ServerLabels = map[string]string{"zone": "east"}
	dedicated := createTestSession(20, "dedicated", false)
	dedicated.ServerLabels = map[string]string{sessionutil.LabelResourceGroup: "y_donor", "zone": "west"}
	hidden := createTestSession(30, "hidden", false)
	hidden.ServerLabels = map[string]string{"zone": "west"}
	s := newWorkerTestServer(t, []*querypb.ResourceGroup{
		{Name: "z_donor", Nodes: []int64{10}, Config: workerGroupConfig(1, "")},
		{Name: "y_donor", Nodes: []int64{20}, Config: workerGroupConfig(1, "")},
		{Name: "a_hidden", Nodes: []int64{30}, Config: workerGroupConfig(1, "east")},
	}, node, dedicated, hidden)
	s.listTestNodes(map[string]*sessionutil.Session{"worker": node, "dedicated": dedicated, "hidden": hidden})
	require.NoError(t, s.meta.AlterResourceGroups(ctx, map[string]*rgpb.ResourceGroupConfig{
		"z_donor": workerGroupConfig(0, ""), "y_donor": workerGroupConfig(0, ""),
		"a_hidden": workerGroupConfig(1, "east"),
		"a_west":   workerGroupConfig(1, "west"), "b_east": workerGroupConfig(1, "east"),
	}))
	assert.Empty(t, s.candidates("a_hidden"))
	assert.Equal(t, []int64{30}, s.meta.GetResourceGroup(ctx, "a_hidden").GetAllNodes())
	assert.Equal(t, "a_hidden", s.meta.GetResourceGroupByNodeID(30))
	assert.Empty(t, s.meta.GetResourceGroup(ctx, "a_west").GetAllNodes())
	assert.Equal(t, "y_donor", s.meta.GetResourceGroupByNodeID(20))
	assert.Equal(t, "b_east", s.meta.GetResourceGroupByNodeID(10))
	assert.Equal(t, []int64{10}, s.candidates("b_east"))
}

func TestWorkerSuspension(t *testing.T) {
	for _, group := range []string{"", "dedicated"} {
		t.Run("label="+group, func(t *testing.T) {
			ctx := t.Context()
			node := createTestSession(10, "worker", false)
			if group != "" {
				node.ServerLabels = map[string]string{sessionutil.LabelResourceGroup: group}
			}
			s := newWorkerTestServer(t, nil, node)
			sessions := map[string]*sessionutil.Session{"worker": node}
			s.listTestNodes(sessions)
			rg := s.meta.GetResourceGroupByNodeID(10)
			require.NotEmpty(t, rg)
			require.Equal(t, []int64{10}, s.candidates(rg))
			s.suspend(t, 10)
			s.onNode(10, &qnmanager.NodeInfo{ServerID: 10, Address: node.Address, ServerLabels: node.ServerLabels})
			check := func() {
				assert.True(t, s.meta.IsNodeSuspended(10))
				assert.Empty(t, s.meta.GetResourceGroupByNodeID(10))
				assert.Empty(t, s.candidates(rg))
				info := s.cache.GetNode(10).Info()
				require.True(t, info.Alive)
				require.False(t, info.Stopping)
			}
			check()
			for range 2 {
				s.listTestNodes(sessions)
				check()
			}
			s.applyTestEvent(&sessionutil.SessionEvent{EventType: sessionutil.SessionAddEvent, Session: node})
			s.meta.AssignPendingIncomingNode(ctx)
			require.NoError(t, s.meta.AutoRecoverResourceGroup(ctx, rg))
			check()
			s.resume(t, 10)
			require.False(t, s.meta.IsNodeSuspended(10))
			require.Equal(t, []int64{10}, s.candidates(rg))
		})
	}
}

func TestWorkerAdmissionRetryAndSuspension(t *testing.T) {
	ctx := t.Context()
	node := createTestSession(10, "worker", false)
	s := newWorkerTestServer(t, nil, node)
	t.Run("save unavailable", func(t *testing.T) {
		fail := mockey.Mock(querycoord.Catalog.SaveResourceGroup).Return(merr.ErrServiceUnavailable).Build()
		defer fail.UnPatch()
		s.applyTestEvent(&sessionutil.SessionEvent{EventType: sessionutil.SessionAddEvent, Session: node})
		require.Equal(t, 1, s.meta.CheckIncomingNodeNum(ctx))
		assert.False(t, s.meta.IsNodeSuspended(10))
		s.suspend(t, 10)
		s.meta.AssignPendingIncomingNode(ctx)
		require.Zero(t, s.meta.CheckIncomingNodeNum(ctx))
		s.resume(t, 10)
		assert.False(t, s.meta.IsNodeSuspended(10))
		require.Equal(t, 1, s.meta.CheckIncomingNodeNum(ctx))
		require.Empty(t, s.candidates(meta.DefaultResourceGroupName))
	})
	s.meta.AssignPendingIncomingNode(ctx)
	require.Zero(t, s.meta.CheckIncomingNodeNum(ctx))
	require.Equal(t, []int64{10}, s.candidates(meta.DefaultResourceGroupName))
	s.suspend(t, 10)
	replacement := createTestSession(20, node.Address, false)
	s.onNode(20, &qnmanager.NodeInfo{ServerID: 20, Address: replacement.Address})
	s.applyTestEvent(&sessionutil.SessionEvent{EventType: sessionutil.SessionAddEvent, Session: replacement})
	require.False(t, s.meta.IsNodeSuspended(10))
	require.False(t, s.meta.IsNodeSuspended(20))
	require.Equal(t, []int64{20}, s.candidates(meta.DefaultResourceGroupName))
	s.suspend(t, 20)
	s.listTestNodes(nil)
	require.False(t, s.meta.IsNodeSuspended(20))
}

func TestWorkerSuspensionAndStopping(t *testing.T) {
	ctx := t.Context()
	node := createTestSession(10, "worker", false)
	embedded := createTestSession(20, "embedded", false)
	embedded.ServerLabels = map[string]string{sessionutil.LegacyLabelStreamingNodeEmbeddedQueryNode: "1"}
	// Even an old physical binding cannot authorize an embedded session.
	s := newWorkerTestServer(t, []*querypb.ResourceGroup{
		{Name: meta.DefaultResourceGroupName, Nodes: []int64{20}, Config: meta.NewResourceGroupConfig(0, 2)},
	}, node)
	sessions := map[string]*sessionutil.Session{"worker": node, "embedded": embedded}
	s.listTestNodes(sessions)
	s.suspend(t, 10)
	list, err := s.ListQueryNode(ctx, &querypb.ListQueryNodeRequest{})
	require.NoError(t, merr.CheckRPCCall(list, err))
	states := make(map[int64]string)
	for _, info := range list.GetNodeInfos() {
		states[info.ID] = info.State
	}
	require.Equal(t, map[int64]string{10: session.SuspendStateName, 20: session.NormalStateName}, states)
	suspended, err := s.IsNodeSuspended(ctx, 20)
	require.NoError(t, err)
	require.False(t, suspended)
	require.ErrorIs(t, merr.CheckRPCCall(s.ResumeNode(ctx, &querypb.ResumeNodeRequest{NodeID: 20})), merr.ErrParameterInvalid)
	require.Empty(t, s.meta.GetResourceGroupByNodeID(20))
	require.Zero(t, s.meta.CheckIncomingNodeNum(ctx))
	node.Stopping = true
	s.listTestNodes(sessions)
	require.True(t, s.meta.IsNodeSuspended(10))
	s.resume(t, 10)
	require.False(t, s.meta.IsNodeSuspended(10))
	require.True(t, s.nodeMgr.Get(10).IsStoppingState())
	require.Empty(t, s.meta.GetResourceGroupByNodeID(10))
	require.Empty(t, s.candidates(meta.DefaultResourceGroupName))
	s.suspend(t, 10)
	s.applyTestEvent(&sessionutil.SessionEvent{EventType: sessionutil.SessionDelEvent, Session: node})
	require.False(t, s.meta.IsNodeSuspended(10))
}

func TestWorkerLabelRefreshAndReadmission(t *testing.T) {
	ctx := t.Context()
	node := createTestSession(10, "worker", false)
	node.ServerLabels = map[string]string{"zone": "east"}
	s := newWorkerTestServer(t, []*querypb.ResourceGroup{{Name: "rg", Config: workerGroupConfig(1, "east")}}, node)
	add := &sessionutil.SessionEvent{EventType: sessionutil.SessionAddEvent, Session: node}
	s.applyTestEvent(add)
	require.Equal(t, []int64{10}, s.candidates("rg"))
	s.nodeMgr.Get(10).UpdateStats(session.WithMemCapacity(100))
	node.ServerLabels["zone"] = "west"
	assert.Equal(t, "east", s.nodeMgr.Get(10).Labels()["zone"], "installed labels are immutable until the next event")
	s.applyTestEvent(add)
	require.Empty(t, s.candidates("rg"))
	node.ServerLabels = map[string]string{"zone": "east"}
	s.listTestNodes(map[string]*sessionutil.Session{"worker": node})
	require.Equal(t, 100.0, s.nodeMgr.Get(10).MemCapacity())
	require.Equal(t, []int64{10}, s.candidates("rg"))
	s.suspend(t, 10)
	node.ServerLabels = map[string]string{"zone": "west", sessionutil.LabelResourceGroup: "rg"}
	s.onNode(10, &qnmanager.NodeInfo{ServerID: 10, Address: node.Address, ServerLabels: node.ServerLabels})
	s.applyTestEvent(add)
	require.Empty(t, s.candidates("rg"))
	s.resume(t, 10)
	require.False(t, s.meta.IsNodeSuspended(10))
	require.Empty(t, s.meta.GetResourceGroupByNodeID(10))
	require.Equal(t, 1, s.meta.CheckIncomingNodeNum(ctx))
	s.meta.AssignPendingIncomingNode(ctx)
	require.Empty(t, s.candidates("rg"))
	require.Empty(t, s.candidates(meta.DefaultResourceGroupName))
	require.NoError(t, s.meta.AlterResourceGroups(ctx, map[string]*rgpb.ResourceGroupConfig{"rg": workerGroupConfig(1, "west")}))
	s.meta.AssignPendingIncomingNode(ctx)
	require.Zero(t, s.meta.CheckIncomingNodeNum(ctx))
	require.Equal(t, []int64{10}, s.candidates("rg"))
}

func TestWorkerDedicatedGroupChange(t *testing.T) {
	for _, via := range []string{"cold", "relist", "add", "mismatch", "failed-create", "failed-transfer"} {
		t.Run(via, func(t *testing.T) {
			ctx := t.Context()
			node := createTestSession(10, "worker", false)
			node.ServerLabels = map[string]string{"zone": "east"}
			groups := []*querypb.ResourceGroup{{Name: "old", Nodes: []int64{10}, Config: workerGroupConfig(1, "")}}
			if via == "mismatch" || via == "failed-transfer" {
				groups = append(groups, &querypb.ResourceGroup{Name: "new", Config: workerGroupConfig(1, "east")})
			}
			s := newWorkerTestServer(t, groups, node)
			sessions := map[string]*sessionutil.Session{"worker": node}
			if via != "cold" {
				s.listTestNodes(sessions)
				require.Equal(t, []int64{10}, s.candidates("old"))
			} else {
				require.Empty(t, s.candidates("old"), "a recovered binding needs a QC session")
			}
			node.ServerLabels[sessionutil.LabelResourceGroup] = "new"
			if via == "mismatch" {
				node.ServerLabels["zone"] = "west"
			}
			add := &sessionutil.SessionEvent{EventType: sessionutil.SessionAddEvent, Session: node}
			switch via {
			case "cold", "relist":
				s.listTestNodes(sessions)
			case "failed-create", "failed-transfer":
				t.Run("save failure", func(t *testing.T) {
					fail := mockey.Mock(querycoord.Catalog.SaveResourceGroup).Return(merr.ErrServiceUnavailable).Build()
					defer fail.UnPatch()
					s.applyTestEvent(add)
					require.Equal(t, 1, fail.Times())
				})
			default:
				s.applyTestEvent(add)
			}
			// RM must withdraw the old binding even before the resolver catches up.
			assert.Empty(t, s.candidates("old"))
			if via == "mismatch" || via == "failed-transfer" || via == "failed-create" {
				require.Empty(t, s.candidates("new"))
				require.Equal(t, "old", s.meta.GetResourceGroupByNodeID(10))
				require.Equal(t, 1, s.meta.CheckIncomingNodeNum(ctx))
				if via == "mismatch" {
					s.meta.AssignPendingIncomingNode(ctx)
					require.Empty(t, s.candidates("new"))
					require.NoError(t, s.meta.AlterResourceGroups(ctx, map[string]*rgpb.ResourceGroupConfig{"new": workerGroupConfig(1, "west")}))
				}
				s.meta.AssignPendingIncomingNode(ctx)
			}
			require.Zero(t, s.meta.CheckIncomingNodeNum(ctx))
			require.Equal(t, "new", s.meta.GetResourceGroupByNodeID(10))
			require.Empty(t, s.meta.GetResourceGroup(ctx, "old").GetAllNodes())
			require.Equal(t, []int64{10}, s.candidates("new"))
			s.onNode(10, &qnmanager.NodeInfo{ServerID: 10, Address: node.Address, ServerLabels: node.ServerLabels})
			require.Equal(t, []int64{10}, s.candidates("new"))
			fresh := meta.NewResourceManager(s.store, s.nodeMgr)
			require.NoError(t, fresh.Recover(ctx))
			require.Equal(t, "new", fresh.GetResourceGroupByNodeID(10))
		})
	}
}

func TestWorkerRepeatedAddWithdrawsBinding(t *testing.T) {
	for _, label := range []string{"", sessionutil.LabelStreamingNodeEmbeddedQueryNode, sessionutil.LegacyLabelStreamingNodeEmbeddedQueryNode} {
		t.Run("stopping-or-embedded="+label, func(t *testing.T) {
			node := createTestSession(10, "worker", false)
			s := newWorkerTestServer(t, nil, node)
			add := &sessionutil.SessionEvent{EventType: sessionutil.SessionAddEvent, Session: node}
			s.applyTestEvent(add)
			require.Equal(t, []int64{10}, s.candidates(meta.DefaultResourceGroupName))
			if label == "" {
				node.Stopping = true
			} else {
				node.ServerLabels = map[string]string{label: "1"}
			}
			s.applyTestEvent(add)
			if node.Stopping {
				// An older Add must not clear a recorded stopping state.
				node.Stopping = false
				s.applyTestEvent(add)
				require.True(t, s.nodeMgr.Get(10).IsStoppingState())
			}
			assert.Empty(t, s.candidates(meta.DefaultResourceGroupName))
			assert.Empty(t, s.meta.GetResourceGroupByNodeID(10))
			assert.Zero(t, s.meta.CheckIncomingNodeNum(t.Context()))
			assert.False(t, s.meta.IsNodeSuspended(10))
		})
	}
}
