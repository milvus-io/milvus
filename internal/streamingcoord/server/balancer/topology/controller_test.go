package topology

import (
	"context"
	"maps"
	"path"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	"github.com/milvus-io/milvus/internal/metastore/kv/streamingcoord"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/etcd"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func setupTopologyKV(t *testing.T) kv.MetaKv {
	t.Helper()
	paramtable.Init()
	client, err := etcd.GetRemoteEtcdClient(paramtable.Get().EtcdCfg.Endpoints.GetAsStrings())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Close()) })
	kv := etcdkv.NewEtcdKV(client, path.Join("test-wal-replica", uuid.NewString()))
	t.Cleanup(func() { require.NoError(t, kv.RemoveWithPrefix(context.Background(), streamingcoord.MetaPrefix)) })
	return kv
}

func TestRecoverMigratedPChannel(t *testing.T) {
	ctx := t.Context()
	store := setupTopologyKV(t)
	legacy := &streamingpb.PChannelMeta{
		Channel:   &streamingpb.PChannelInfo{Name: "p", Term: 3},
		Histories: []*streamingpb.PChannelAssignmentLog{{Term: 8}},
	}
	require.NoError(t, streamingcoord.NewCataLog(store).SavePChannels(ctx, []*streamingpb.PChannelMeta{legacy}))
	catalog := streamingcoord.NewReplicaTopologyCatalog(store)
	require.NoError(t, catalog.MigrateLegacyPChannels(ctx))
	c, err := Recover(ctx, catalog, func(context.Context) (uint64, error) { return 1, nil })
	require.NoError(t, err)
	nodes := map[int64]*types.StreamingNodeInfoWithResourceGroup{10: {ResourceGroup: "primary"}}
	writers := map[string]int64{"p": 10}
	require.NoError(t, c.Plan(ctx, writers, nil, nodes, nodes, nil, nil))
	request := c.Request(nodes, nil)
	require.Len(t, request.Topologies, 1)
	require.True(t, proto.Equal(&streamingpb.WALReplicaTopology{Pchannel: "p", Revision: 1, WriterTerm: 8}, request.Topologies[0]))

	require.NoError(t, c.Plan(ctx, writers, nil, nodes, nodes, nil, map[int64]*streamingpb.SyncWALReplicasResponse{10: {ObservedRevision: 1}}))
	next, err := catalog.Get(ctx, "p")
	require.NoError(t, err)
	require.EqualValues(t, 2, next.Revision)
	require.EqualValues(t, 9, next.WriterTerm)
	require.EqualValues(t, 1, next.WriterReplicaId)
	require.Len(t, next.Members, 1)
	require.Equal(t, next.WriterReplicaId, next.Members[0].WalReplicaId)
	require.EqualValues(t, 10, next.Members[0].NodeId)
}

func TestRecoverTopologyFromEtcd(t *testing.T) {
	catalog := streamingcoord.NewReplicaTopologyCatalog(setupTopologyKV(t))
	var seq uint64
	allocate := func(context.Context) (uint64, error) { seq++; return seq, nil }
	c, err := Recover(t.Context(), catalog, allocate)
	require.NoError(t, err)
	nodes := map[int64]*types.StreamingNodeInfoWithResourceGroup{1: {ResourceGroup: "a"}, 2: {ResourceGroup: "b"}}
	writers := map[string]int64{"p": 1, "q": 1}
	require.NoError(t, c.Plan(t.Context(), writers, nil, nodes, nodes, nil, nil))
	initial := c.Request(nodes, nil)
	require.Len(t, initial.Topologies, 2)
	require.Empty(t, initial.ConfirmedQueryMemberships)
	delayed, err := Recover(t.Context(), catalog, allocate)
	require.NoError(t, err)
	offline, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = Recover(offline, catalog, allocate)
	require.Error(t, err)
	require.True(t, proto.Equal(initial, delayed.Request(nodes, nil)))
	writerMember := initial.Topologies[0].Members[1]
	require.EqualValues(t, 2, writerMember.NodeId)
	writers["p"] = 2
	require.NoError(t, c.Plan(t.Context(), writers, nil, nodes, nodes, nil, nil))
	require.True(t, proto.Equal(initial, c.Request(nodes, nil)), "live writer must report RW before reassignment")
	p := initial.Topologies[0]
	local := &streamingpb.LocalWALReplica{Pchannel: "p", WalReplicaId: p.WriterReplicaId, State: streamingpb.LocalWALReplica_PREPARING}
	ready := map[int64]*streamingpb.SyncWALReplicasResponse{1: {
		ObservedRevision: initial.Topologies[1].Revision, Replicas: []*streamingpb.LocalWALReplica{local},
	}}
	require.NoError(t, c.Plan(t.Context(), writers, nil, nodes, nodes, nil, ready))
	require.True(t, proto.Equal(initial, c.Request(nodes, nil)))
	local.State, local.WriterTerm = streamingpb.LocalWALReplica_RW, proto.Int64(p.WriterTerm-1)
	require.NoError(t, c.Plan(t.Context(), writers, nil, nodes, nodes, nil, ready))
	require.True(t, proto.Equal(initial, c.Request(nodes, nil)), "RW at an old term cannot release the grant")
	local.WriterTerm = proto.Int64(p.WriterTerm)
	require.NoError(t, c.Plan(t.Context(), writers, nil, nodes, nodes, nil, ready))
	require.Error(t, delayed.Plan(t.Context(), writers, nil, nodes, nodes, nil, ready))
	require.Nil(t, delayed.Request(nodes, nil), "failed CAS invalidates the old broadcast")
	targets, confirmed := delayed.Writers(nodes, ready)
	require.EqualValues(t, 1, targets["p"])
	require.Contains(t, confirmed, "p")
	require.True(t, delayed.stale)
	require.Error(t, delayed.Plan(offline, writers, nil, nodes, nodes, nil, ready))
	require.Nil(t, delayed.Request(nodes, nil), "cannot broadcast until catalog reload succeeds")
	require.NoError(t, delayed.Plan(t.Context(), writers, nil, nodes, nodes, nil, ready))
	require.False(t, delayed.stale)
	latest := c.Request(nodes, nil)
	require.True(t, proto.Equal(latest, delayed.Request(nodes, nil)))
	require.Equal(t, writerMember.WalReplicaId, latest.Topologies[0].WriterReplicaId)
	require.Equal(t, initial.Topologies[0].WriterTerm+1, latest.Topologies[0].WriterTerm)
	require.Equal(t, initial.Topologies[1].Revision, latest.Topologies[1].Revision)
	revision := latest.Topologies[0].Revision
	reports := map[int64]*streamingpb.SyncWALReplicasResponse{1: {ObservedRevision: revision}, 2: {ObservedRevision: revision, Replicas: []*streamingpb.LocalWALReplica{{Pchannel: "p", WalReplicaId: writerMember.WalReplicaId, State: streamingpb.LocalWALReplica_RW, WriterTerm: proto.Int64(latest.Topologies[0].WriterTerm)}, {Pchannel: "q", WalReplicaId: 100}}}}
	require.Equal(t, []string{"p"}, c.Request(nodes, reports).ConfirmedQueryMemberships)
	reports[2].Replicas = nil
	require.Equal(t, []string{"p", "q"}, c.Request(nodes, reports).ConfirmedQueryMemberships)
	require.NoError(t, c.Plan(t.Context(), writers, nil, nodes, nodes, nil, reports))
	require.True(t, proto.Equal(latest, c.Request(nodes, nil)))
	// An old response from the designated writer cannot authorize reassignment.
	node := latest.Topologies[0].Members[0]
	reports[node.NodeId].Replicas = []*streamingpb.LocalWALReplica{{Pchannel: "p", WalReplicaId: node.WalReplicaId, State: streamingpb.LocalWALReplica_RO}}
	reports[2].Replicas = []*streamingpb.LocalWALReplica{{Pchannel: "p", WalReplicaId: writerMember.WalReplicaId, State: streamingpb.LocalWALReplica_RO}}
	reports[2].ObservedRevision--
	writers["p"] = 1
	require.NoError(t, c.Plan(t.Context(), writers, nil, nodes, nodes, nil, reports))
	require.True(t, proto.Equal(latest, c.Request(nodes, nil)))
	reports[2].ObservedRevision = revision
	require.NoError(t, c.Plan(t.Context(), writers, nil, nodes, nodes, nil, reports))
	renewed := c.Request(nodes, nil)
	require.Greater(t, renewed.Topologies[0].Revision, revision)
	require.Equal(t, node.WalReplicaId, renewed.Topologies[0].WriterReplicaId, "new policy selects node 1 after the terminal reader report")
	require.Equal(t, latest.Topologies[0].WriterTerm+1, renewed.Topologies[0].WriterTerm)
	require.NoError(t, c.Plan(t.Context(), writers, nil, nodes, nodes, nil, reports))
	require.True(t, proto.Equal(renewed, c.Request(nodes, nil)))
}

func TestPlanReplicaOutcomes(t *testing.T) {
	catalog := streamingcoord.NewReplicaTopologyCatalog(setupTopologyKV(t))
	var seq uint64
	allocate := func(context.Context) (uint64, error) { seq++; return seq, nil }
	c, err := Recover(t.Context(), catalog, allocate)
	require.NoError(t, err)
	nodes := map[int64]*types.StreamingNodeInfoWithResourceGroup{1: {ResourceGroup: "a"}, 2: {ResourceGroup: "b"}}
	writers := map[string]int64{"p": 1}
	reports := map[int64]*streamingpb.SyncWALReplicasResponse{}
	step := func() *streamingpb.WALReplicaTopology {
		t.Helper()
		require.NoError(t, c.Plan(t.Context(), writers, nil, nodes, nodes, nil, reports))
		return c.desired["p"]
	}
	initial := step()
	readerID := initial.Members[1].WalReplicaId
	reports[1] = &streamingpb.SyncWALReplicasResponse{ObservedRevision: initial.Revision, Replicas: []*streamingpb.LocalWALReplica{
		{Pchannel: "p", WalReplicaId: readerID, State: streamingpb.LocalWALReplica_CLOSED},
		{Pchannel: "q", WalReplicaId: initial.WriterReplicaId, State: streamingpb.LocalWALReplica_CLOSED},
	}}
	require.Same(t, initial, step(), "wrong reporting node or PChannel cannot close a member")

	reports[1].Replicas = []*streamingpb.LocalWALReplica{{Pchannel: "p", WalReplicaId: initial.WriterReplicaId, State: streamingpb.LocalWALReplica_RO}}
	reports[2] = &streamingpb.SyncWALReplicasResponse{ObservedRevision: initial.Revision, Replicas: []*streamingpb.LocalWALReplica{
		{Pchannel: "p", WalReplicaId: readerID, State: streamingpb.LocalWALReplica_CLOSED},
	}}
	c.allocate = func(context.Context) (uint64, error) { return 0, context.DeadlineExceeded }
	require.ErrorIs(t, c.Plan(t.Context(), writers, nil, nodes, nodes, nil, reports), context.DeadlineExceeded)
	require.Same(t, initial, c.Request(nodes, nil).Topologies[0], "an allocation timeout cannot alter the published authority")
	c.allocate = allocate
	before := time.Now()
	renewed := step()
	limitedUntil := c.retryAfter["p"]
	maxInterval := paramtable.Get().StreamingCfg.WALBalancerBackoffMaxInterval.GetAsDurationByParse()
	require.False(t, limitedUntil.Before(before.Add(maxInterval)))
	require.False(t, limitedUntil.After(time.Now().Add(maxInterval)))
	c.Request(nodes, reports)
	require.Equal(t, limitedUntil, c.retryAfter["p"])
	require.Greater(t, renewed.Revision, initial.Revision)
	require.Equal(t, initial.WriterReplicaId, renewed.WriterReplicaId)
	require.Equal(t, initial.WriterTerm+1, renewed.WriterTerm)
	require.NotEqual(t, readerID, renewed.Members[1].WalReplicaId)
	require.Same(t, renewed, step(), "duplicate old report cannot repeat the allocation")

	reports[1].ObservedRevision = renewed.Revision
	reports[1].Replicas[0].State = streamingpb.LocalWALReplica_CLOSED
	c.retryAfter["p"] = time.Now().Add(time.Hour)
	require.Same(t, renewed, step(), "repeated open failures are rate limited")
	c.retryAfter["p"] = time.Now().Add(-time.Second)
	replaced := step()
	require.NotEqual(t, renewed.WriterReplicaId, replaced.WriterReplicaId)
	require.Equal(t, renewed.WriterTerm+1, replaced.WriterTerm)
	require.Equal(t, renewed.Members[1], replaced.Members[1])

	// A subsequent failure of the reader alone preserves the active writer.
	reports[2].ObservedRevision = replaced.Revision
	reports[2].Replicas[0].WalReplicaId = replaced.Members[1].WalReplicaId
	c.retryAfter["p"] = time.Now().Add(-time.Second)
	repaired := step()
	require.Equal(t, replaced.WriterReplicaId, repaired.WriterReplicaId)
	require.Equal(t, replaced.WriterTerm, repaired.WriterTerm)
	require.NotEqual(t, replaced.Members[1].WalReplicaId, repaired.Members[1].WalReplicaId)
}

func TestRetrySyncUntilAllReplicasConverge(t *testing.T) {
	paramtable.Init()
	interval := &paramtable.Get().StreamingCfg.WALBalancerBackoffMaxInterval
	old := interval.SwapTempValue("100ms")
	defer interval.SwapTempValue(old)
	synctest.Test(t, func(t *testing.T) {
		c := &Controller{desired: map[string]*streamingpb.WALReplicaTopology{"p": {
			Pchannel: "p", Revision: 10, WriterReplicaId: 1, WriterTerm: 7,
			Members: []*streamingpb.WALReplicaPlacement{{NodeId: 1, WalReplicaId: 1}, {NodeId: 2, WalReplicaId: 2}},
		}}}
		live := map[int64]*types.StreamingNodeInfoWithResourceGroup{1: {}, 2: {}}
		reports := map[int64]*streamingpb.SyncWALReplicasResponse{}
		sync := func() <-chan time.Time {
			c.Request(live, reports)
			return c.RetryTimer()
		}
		first := sync()
		time.Sleep(50 * time.Millisecond)
		require.NotNil(t, first, "missing control streams need a retry")
		reports[1] = &streamingpb.SyncWALReplicasResponse{ObservedRevision: 10, Replicas: []*streamingpb.LocalWALReplica{
			{Pchannel: "p", WalReplicaId: 1, State: streamingpb.LocalWALReplica_PREPARING},
		}}
		require.Equal(t, first, sync(), "balance events must not postpone an existing retry")
		select {
		case <-first:
		case <-time.After(time.Second):
			t.Fatal("retry of an idle channel did not fire")
		}
		require.NotEqual(t, first, sync(), "while a member is preparing each timeout schedules the next retry")
		rw := reports[1].Replicas[0]
		rw.State = streamingpb.LocalWALReplica_RW
		rw.WriterTerm = proto.Int64(7)
		reports[2] = &streamingpb.SyncWALReplicasResponse{ObservedRevision: 9}
		require.NotNil(t, sync(), "stale inventory")
		reports[2].ObservedRevision = 10
		require.NotNil(t, sync(), "missing member in a current inventory")
		reports[2].Replicas = []*streamingpb.LocalWALReplica{{Pchannel: "p", WalReplicaId: 2, State: streamingpb.LocalWALReplica_RO}}
		rw.WriterTerm = proto.Int64(6)
		require.NotNil(t, sync(), "old writer term")
		rw.WriterTerm = proto.Int64(7)
		reports[2].Replicas = append(reports[2].Replicas, &streamingpb.LocalWALReplica{Pchannel: "p", WalReplicaId: 3})
		require.NotNil(t, sync(), "retiring instance on an otherwise ready node")
		reports[2].Replicas = reports[2].Replicas[:1]
		require.Nil(t, sync(), "ready topology has no retry timer")
	})
}

func TestPlanReopenWaitsForCompleteDrainedInventory(t *testing.T) {
	catalog := streamingcoord.NewReplicaTopologyCatalog(setupTopologyKV(t))
	var seq uint64
	allocate := func(context.Context) (uint64, error) { seq++; return seq, nil }
	nodes := map[int64]*types.StreamingNodeInfoWithResourceGroup{1: {ResourceGroup: "primary"}, 2: {ResourceGroup: "other"}}
	c, err := Recover(t.Context(), catalog, allocate)
	require.NoError(t, err)
	writers := map[string]int64{"p": 1, "q": 1}
	reports := map[int64]*streamingpb.SyncWALReplicasResponse{}
	plan := func() {
		t.Helper()
		require.NoError(t, c.Plan(t.Context(), writers, nil, nodes, nodes, nil, reports))
	}
	plan()
	old := c.desired["p"]
	writers["p"] = 0
	plan()
	closed := c.desired["p"]
	require.Empty(t, closed.Members)
	require.Equal(t, old.WriterTerm, closed.WriterTerm)
	c, err = Recover(t.Context(), catalog, allocate)
	require.NoError(t, err)
	writers["p"] = 1
	reports[1] = &streamingpb.SyncWALReplicasResponse{ObservedRevision: closed.Revision}
	reports[2] = &streamingpb.SyncWALReplicasResponse{ObservedRevision: closed.Revision - 1}
	plan()
	require.True(t, proto.Equal(closed, c.desired["p"]), "live nodes must have observed the empty topology")
	reports[2].ObservedRevision = closed.Revision
	reports[2].Replicas = []*streamingpb.LocalWALReplica{{Pchannel: "p", WalReplicaId: old.Members[1].WalReplicaId, State: streamingpb.LocalWALReplica_PREPARING}}
	plan()
	require.True(t, proto.Equal(closed, c.desired["p"]), "draining IDs may still hold resources")
	delete(nodes, 2)
	plan()
	require.Len(t, c.desired["p"].Members, 1)
	require.Greater(t, c.desired["p"].Revision, closed.Revision)
	require.Greater(t, c.desired["p"].WriterTerm, closed.WriterTerm)
	require.NotEqual(t, old.WriterReplicaId, c.desired["p"].WriterReplicaId)
}

func TestWriterReportsMatchTheGrant(t *testing.T) {
	c := &Controller{desired: map[string]*streamingpb.WALReplicaTopology{
		"p": {
			Pchannel: "p", Revision: 10, WriterReplicaId: 101, WriterTerm: 8,
			Members: []*streamingpb.WALReplicaPlacement{{NodeId: 1, WalReplicaId: 101}},
		},
		"q": {Pchannel: "q", Revision: 11},
	}}
	nodes := map[int64]*types.StreamingNodeInfoWithResourceGroup{1: {StreamingNodeInfo: types.StreamingNodeInfo{ServerID: 1}}}
	for _, tc := range []struct {
		name                          string
		node, revision, replica, term int64
		state                         streamingpb.LocalWALReplica_State
		confirmed                     bool
	}{
		{"current", 1, 11, 101, 8, streamingpb.LocalWALReplica_RW, true},
		{"another channel advanced", 1, 10, 101, 8, streamingpb.LocalWALReplica_RW, true},
		{"superseded revision", 1, 9, 101, 8, streamingpb.LocalWALReplica_RW, false},
		{"superseded term", 1, 11, 101, 7, streamingpb.LocalWALReplica_RW, false},
		{"wrong lifetime", 1, 11, 100, 8, streamingpb.LocalWALReplica_RW, false},
		{"lost registration", 2, 11, 101, 8, streamingpb.LocalWALReplica_RW, false},
		{"promotion pending", 1, 11, 101, 0, streamingpb.LocalWALReplica_PREPARING, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reports := map[int64]*streamingpb.SyncWALReplicasResponse{tc.node: {ObservedRevision: tc.revision, Replicas: []*streamingpb.LocalWALReplica{
				{Pchannel: "p", WalReplicaId: tc.replica, State: tc.state, WriterTerm: proto.Int64(tc.term)},
			}}}
			targets, confirmed := c.Writers(nodes, reports)
			require.EqualValues(t, 1, targets["p"])
			writer, ok := confirmed["p"]
			require.Equal(t, tc.confirmed, ok)
			if ok {
				require.EqualValues(t, 8, writer.Channel.Term)
				require.EqualValues(t, 101, writer.Channel.WALReplicaID)
				require.EqualValues(t, 1, writer.Node.ServerID)
			}
		})
	}
}

func TestRetrySyncBackoff(t *testing.T) {
	paramtable.Init()
	cfg := &paramtable.Get().StreamingCfg
	initialInterval := cfg.WALBalancerBackoffInitialInterval.SwapTempValue("10ms")
	defer cfg.WALBalancerBackoffInitialInterval.SwapTempValue(initialInterval)
	multiplier := cfg.WALBalancerBackoffMultiplier.SwapTempValue("2")
	defer cfg.WALBalancerBackoffMultiplier.SwapTempValue(multiplier)
	maxInterval := cfg.WALBalancerBackoffMaxInterval.SwapTempValue("5s")
	defer cfg.WALBalancerBackoffMaxInterval.SwapTempValue(maxInterval)
	synctest.Test(t, func(t *testing.T) {
		topology := &streamingpb.WALReplicaTopology{Pchannel: "p", Revision: 1}
		c := &Controller{desired: map[string]*streamingpb.WALReplicaTopology{"p": topology}}
		live := map[int64]*types.StreamingNodeInfoWithResourceGroup{1: {}}
		check := func(ms int) {
			t.Helper()
			start := time.Now()
			c.Request(live, nil)
			require.NotNil(t, c.RetryTimer())
			<-c.RetryTimer()
			require.Equal(t, time.Duration(ms)*time.Millisecond, time.Since(start))
		}
		for _, interval := range []string{"0s", "-1s", "5s"} {
			cfg.WALBalancerBackoffMaxInterval.SwapTempValue(interval)
			topology.Revision++
			for _, ms := range []int{100, 200, 400, 800, 1000, 1000} {
				check(ms)
			}
		}
		c.Request(live, nil)
		timer := c.RetryTimer()
		time.Sleep(50 * time.Millisecond)
		topology.Revision++
		c.Request(live, nil)
		require.Equal(t, timer, c.RetryTimer())
		require.Zero(t, c.retryDelay)
		<-timer
		check(100)
		check(200)
		c.Request(live, map[int64]*streamingpb.SyncWALReplicasResponse{1: {ObservedRevision: topology.Revision}})
		require.Nil(t, c.RetryTimer())
		require.Zero(t, c.retryDelay)
		check(100)
		cfg.WALBalancerBackoffMaxInterval.SwapTempValue("50ms")
		check(50)
		c.Request(nil, nil)
		require.Nil(t, c.RetryTimer())
		require.Zero(t, c.retryDelay)
		check(50)
		cfg.WALBalancerBackoffMaxInterval.SwapTempValue("5s")
		cfg.WALBalancerBackoffInitialInterval.SwapTempValue("150ms")
		cfg.WALBalancerBackoffMultiplier.SwapTempValue("0.5")
		topology.Revision++
		check(150)
		check(150)
	})
}

func TestPlanWarmReaderFailover(t *testing.T) {
	catalog := streamingcoord.NewReplicaTopologyCatalog(setupTopologyKV(t))
	var seq uint64
	c, err := Recover(t.Context(), catalog, func(context.Context) (uint64, error) { seq++; return seq, nil })
	require.NoError(t, err)
	nodes := map[int64]*types.StreamingNodeInfoWithResourceGroup{1: {ResourceGroup: "primary"}, 2: {ResourceGroup: "secondary"}}
	writers := map[string]int64{"p": 1}
	reports := map[int64]*streamingpb.SyncWALReplicasResponse{}
	step := func() *streamingpb.WALReplicaTopology {
		t.Helper()
		require.NoError(t, c.Plan(t.Context(), writers, nil, nodes, nodes, nil, reports))
		return c.desired["p"]
	}
	first := step()
	warm := first.Members[1]
	delete(nodes, 1)
	nodes[3] = &types.StreamingNodeInfoWithResourceGroup{ResourceGroup: "primary"}
	writers["p"] = 3
	reports[2] = &streamingpb.SyncWALReplicasResponse{ObservedRevision: first.Revision, Replicas: []*streamingpb.LocalWALReplica{
		{Pchannel: "p", WalReplicaId: warm.WalReplicaId, State: streamingpb.LocalWALReplica_RO},
	}}
	failover := step()
	require.Equal(t, warm.WalReplicaId, failover.WriterReplicaId)
	require.Equal(t, first.WriterTerm+1, failover.WriterTerm)
	require.Len(t, failover.Members, 2)
	require.EqualValues(t, 3, failover.Members[1].NodeId)
	require.Same(t, failover, step(), "wait for RW before transferring the grant back")
	reports[2] = &streamingpb.SyncWALReplicasResponse{ObservedRevision: failover.Revision, Replicas: []*streamingpb.LocalWALReplica{
		{Pchannel: "p", WalReplicaId: warm.WalReplicaId, State: streamingpb.LocalWALReplica_RW, WriterTerm: proto.Int64(failover.WriterTerm)},
	}}
	back := step()
	require.Equal(t, failover.Members, back.Members)
	require.Equal(t, failover.Members[1].WalReplicaId, back.WriterReplicaId)
	require.Equal(t, failover.WriterTerm+1, back.WriterTerm)
}

func TestPlanFailoverWriterSelection(t *testing.T) {
	for _, tc := range []struct {
		name                                                 string
		pinned, liveWriter, sameGroup, loaded, stale, frozen bool
		targetState                                          streamingpb.LocalWALReplica_State
		want                                                 int64
	}{
		{name: "tie by node ID", want: 2},
		{name: "least loaded", loaded: true, want: 3},
		{name: "prefer target group despite load", sameGroup: true, loaded: true, want: 2},
		{name: "ineligible reader", frozen: true, want: 3},
		{name: "no warm reader in this revision", stale: true, want: 4},
		{name: "manual transfer", pinned: true, want: 4},
		{name: "live writer", liveWriter: true, want: 4},
		{name: "target RO", targetState: streamingpb.LocalWALReplica_RO, want: 4},
		{name: "target RW", targetState: streamingpb.LocalWALReplica_RW, want: 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			catalog := streamingcoord.NewReplicaTopologyCatalog(setupTopologyKV(t))
			current := &streamingpb.WALReplicaTopology{
				Pchannel: "p", Revision: 10, WriterReplicaId: 11, WriterTerm: 5,
				Members: []*streamingpb.WALReplicaPlacement{{NodeId: 1, WalReplicaId: 11}, {NodeId: 3, WalReplicaId: 13}, {NodeId: 2, WalReplicaId: 12}},
			}
			if tc.targetState != 0 {
				current.Members = append(current.Members, &streamingpb.WALReplicaPlacement{NodeId: 4, WalReplicaId: 14})
			}
			require.NoError(t, catalog.Save(t.Context(), nil, current))
			seq := uint64(20)
			c, err := Recover(t.Context(), catalog, func(context.Context) (uint64, error) { seq++; return seq, nil })
			require.NoError(t, err)
			live := map[int64]*types.StreamingNodeInfoWithResourceGroup{2: {ResourceGroup: "b"}, 3: {ResourceGroup: "c"}, 4: {ResourceGroup: "a"}}
			if tc.liveWriter {
				live[1] = &types.StreamingNodeInfoWithResourceGroup{ResourceGroup: "a"}
			}
			if tc.sameGroup {
				live[2].ResourceGroup = "a"
			}
			if tc.loaded {
				c.desired["q"] = &streamingpb.WALReplicaTopology{Pchannel: "q", Members: []*streamingpb.WALReplicaPlacement{{NodeId: 2, WalReplicaId: 16}}}
			}
			eligible := maps.Clone(live)
			if tc.frozen {
				delete(eligible, 2)
			}
			reports := map[int64]*streamingpb.SyncWALReplicasResponse{}
			for _, m := range current.Members {
				r := &streamingpb.LocalWALReplica{Pchannel: "p", WalReplicaId: m.WalReplicaId, State: streamingpb.LocalWALReplica_RO}
				if m.NodeId == 1 {
					r.State, r.WriterTerm = streamingpb.LocalWALReplica_RW, proto.Int64(current.WriterTerm)
				}
				if m.NodeId == 4 {
					r.State = tc.targetState
				}
				reports[m.NodeId] = &streamingpb.SyncWALReplicasResponse{ObservedRevision: current.Revision, Replicas: []*streamingpb.LocalWALReplica{r}}
				if tc.stale {
					reports[m.NodeId].ObservedRevision--
				}
			}
			require.NoError(t, c.Plan(t.Context(), map[string]int64{"p": 4}, map[string]bool{"p": tc.pinned}, eligible, live, nil, reports))
			require.Equal(t, tc.want, c.DesiredWriters()["p"])
		})
	}
}

func TestPlanMigratedWriter(t *testing.T) {
	for _, online := range []bool{true, false} {
		t.Run(map[bool]string{true: "live", false: "offline"}[online], func(t *testing.T) {
			ctx := t.Context()
			catalog := streamingcoord.NewReplicaTopologyCatalog(setupTopologyKV(t))
			old := legacyGrant("p", 1, 1)
			require.NoError(t, catalog.Save(ctx, nil, old))
			seq := uint64(100)
			c, err := Recover(ctx, catalog, func(context.Context) (uint64, error) { seq++; return seq, nil })
			require.NoError(t, err)
			eligible := map[int64]*types.StreamingNodeInfoWithResourceGroup{2: {ResourceGroup: "green"}, 3: {ResourceGroup: "other"}}
			live := maps.Clone(eligible)
			legacy := map[int64]bool{}
			reports := map[int64]*streamingpb.SyncWALReplicasResponse{}
			plan := func(target int64) {
				t.Helper()
				require.NoError(t, c.Plan(ctx, map[string]int64{"p": target}, nil, eligible, live, legacy, reports))
			}
			if online {
				live[1] = &types.StreamingNodeInfoWithResourceGroup{ResourceGroup: "blue"}
				legacy[1] = true
				plan(0)
				plan(1)
				plan(2)
				require.True(t, proto.Equal(old, c.desired["p"]))
				reports[1] = &streamingpb.SyncWALReplicasResponse{ObservedRevision: 1, Replicas: []*streamingpb.LocalWALReplica{
					{Pchannel: "p", WalReplicaId: 11, State: streamingpb.LocalWALReplica_RW, WriterTerm: proto.Int64(7)},
				}}
				plan(2)
				require.True(t, proto.Equal(old, c.desired["p"]), "peers have not reported")
				reports[2] = &streamingpb.SyncWALReplicasResponse{ObservedRevision: 1}
				reports[3] = &streamingpb.SyncWALReplicasResponse{ObservedRevision: 0}
				plan(2)
				require.True(t, proto.Equal(old, c.desired["p"]), "another resource group is behind")
				reports[3] = &streamingpb.SyncWALReplicasResponse{ObservedRevision: 1}
				plan(2)
				closed := c.desired["p"]
				require.Empty(t, closed.Members)
				require.Zero(t, closed.WriterReplicaId)
				require.EqualValues(t, 7, closed.WriterTerm)
				for _, id := range []int64{2, 3} {
					reports[id] = &streamingpb.SyncWALReplicasResponse{ObservedRevision: closed.Revision}
				}
				plan(2)
				require.Same(t, closed, c.desired["p"])
				reports[1] = &streamingpb.SyncWALReplicasResponse{ObservedRevision: closed.Revision}
			} else {
				require.False(t, c.observe(live, reports).complete, "failover must work before peers report")
			}
			plan(2)
			got, err := catalog.Get(ctx, "p")
			require.NoError(t, err)
			require.EqualValues(t, 8, got.WriterTerm)
			require.EqualValues(t, 2, writerNodeID(got))
			require.NotEqual(t, old.WriterReplicaId, got.WriterReplicaId)
			require.Len(t, got.Members, 2)
			require.EqualValues(t, 3, got.Members[1].NodeId)
		})
	}
}

func TestPlanDrainsOneLegacyWriterAtATime(t *testing.T) {
	ctx := t.Context()
	catalog := streamingcoord.NewReplicaTopologyCatalog(setupTopologyKV(t))
	targets := map[string]int64{"p0": 2, "p1": 2, "p2": 2}
	for i, name := range []string{"p0", "p1", "p2"} {
		top := legacyGrant(name, 1, 1)
		top.WriterReplicaId = int64(i + 1)
		top.Members[0].WalReplicaId = top.WriterReplicaId
		require.NoError(t, catalog.Save(ctx, nil, top))
	}
	seq := uint64(100)
	c, err := Recover(ctx, catalog, func(context.Context) (uint64, error) { seq++; return seq, nil })
	require.NoError(t, err)
	eligible := map[int64]*types.StreamingNodeInfoWithResourceGroup{2: {ResourceGroup: "green"}}
	live := maps.Clone(eligible)
	live[1] = &types.StreamingNodeInfoWithResourceGroup{ResourceGroup: "blue"}
	legacy := map[int64]bool{1: true}
	reports := map[int64]*streamingpb.SyncWALReplicasResponse{}
	plan := func() {
		t.Helper()
		require.NoError(t, c.Plan(ctx, targets, nil, eligible, live, legacy, reports))
	}
	ackLegacy := func() {
		report := &streamingpb.SyncWALReplicasResponse{ObservedRevision: c.revision()}
		for name, top := range c.desired {
			if writerNodeID(top) == 1 {
				report.Replicas = append(report.Replicas, &streamingpb.LocalWALReplica{
					Pchannel: name, WalReplicaId: top.WriterReplicaId, State: streamingpb.LocalWALReplica_RW, WriterTerm: proto.Int64(top.WriterTerm),
				})
			}
		}
		reports[1] = report
	}

	ackLegacy()
	plan()
	require.EqualValues(t, 1, writerNodeID(c.desired["p0"]), "green has not reported")
	reports[2] = &streamingpb.SyncWALReplicasResponse{ObservedRevision: c.revision() - 1}
	plan()
	require.EqualValues(t, 1, writerNodeID(c.desired["p0"]), "green is behind")
	reports[2] = &streamingpb.SyncWALReplicasResponse{ObservedRevision: c.revision()}
	plan()
	require.Empty(t, c.desired["p0"].Members)
	require.Equal(t, map[string]int64{"p1": 1, "p2": 1}, c.DesiredWriters())
	// A current legacy report makes p1 and p2 eligible to move, but the
	// green registration has not yet acknowledged the empty topology.
	ackLegacy()
	plan()
	require.Equal(t, map[string]int64{"p1": 1, "p2": 1}, c.DesiredWriters())
	_, serving := c.Writers(live, reports)
	require.Len(t, serving, 2)
	reports[2] = &streamingpb.SyncWALReplicasResponse{ObservedRevision: c.revision()}
	plan()
	require.Equal(t, map[string]int64{"p0": 2, "p1": 1, "p2": 1}, c.DesiredWriters())
	require.EqualValues(t, 8, c.desired["p0"].WriterTerm)

	ackLegacy()
	writer := &streamingpb.LocalWALReplica{Pchannel: "p0", WalReplicaId: c.desired["p0"].WriterReplicaId, State: streamingpb.LocalWALReplica_PREPARING}
	reports[2] = &streamingpb.SyncWALReplicasResponse{ObservedRevision: c.revision(), Replicas: []*streamingpb.LocalWALReplica{writer}}
	plan()
	require.EqualValues(t, 1, c.desired["p1"].Revision)
	writer.State, writer.WriterTerm = streamingpb.LocalWALReplica_RW, proto.Int64(7)
	plan()
	require.EqualValues(t, 1, c.desired["p1"].Revision)

	// Losing the opening writer must not block its own failover.
	delete(live, 2)
	delete(eligible, 2)
	eligible[3] = &types.StreamingNodeInfoWithResourceGroup{ResourceGroup: "green"}
	live[3] = eligible[3]
	targets["p0"], targets["p1"], targets["p2"] = 3, 3, 3
	plan()
	require.Equal(t, map[string]int64{"p0": 3, "p1": 1, "p2": 1}, c.DesiredWriters())
	require.EqualValues(t, 9, c.desired["p0"].WriterTerm)
	ackLegacy()
	reports[3] = &streamingpb.SyncWALReplicasResponse{ObservedRevision: c.revision(), Replicas: []*streamingpb.LocalWALReplica{{
		Pchannel: "p0", WalReplicaId: c.desired["p0"].WriterReplicaId, State: streamingpb.LocalWALReplica_RW, WriterTerm: proto.Int64(9),
	}}}
	plan()
	require.Equal(t, map[string]int64{"p0": 3, "p2": 1}, c.DesiredWriters())
	require.Empty(t, c.desired["p1"].Members)
	require.EqualValues(t, 1, c.desired["p2"].Revision)
}
