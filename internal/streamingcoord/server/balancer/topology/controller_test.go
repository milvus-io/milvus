package topology

import (
	"context"
	"io"
	"path"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	"github.com/milvus-io/milvus/internal/metastore/kv/streamingcoord"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/etcd"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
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
	require.NoError(t, c.Plan(ctx, writers, nodes, nodes, nil))
	request := c.Request(nodes, nil)
	require.Len(t, request.Topologies, 1)
	require.True(t, proto.Equal(&streamingpb.WALReplicaTopology{Pchannel: "p", Revision: 1, WriterTerm: 8}, request.Topologies[0]))

	require.NoError(t, c.Plan(ctx, writers, nodes, nodes, map[int64]*streamingpb.SyncWALReplicasResponse{10: {ObservedRevision: 1}}))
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
	require.NoError(t, c.Plan(t.Context(), writers, nodes, nodes, nil))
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
	require.NoError(t, c.Plan(t.Context(), writers, nodes, nodes, nil))
	require.True(t, proto.Equal(initial, c.Request(nodes, nil)), "live writer must report RW before reassignment")
	p := initial.Topologies[0]
	local := &streamingpb.LocalWALReplica{Pchannel: "p", WalReplicaId: p.WriterReplicaId, State: streamingpb.LocalWALReplica_PREPARING}
	ready := map[int64]*streamingpb.SyncWALReplicasResponse{1: {
		ObservedRevision: initial.Topologies[1].Revision, Replicas: []*streamingpb.LocalWALReplica{local},
	}}
	require.NoError(t, c.Plan(t.Context(), writers, nodes, nodes, ready))
	require.True(t, proto.Equal(initial, c.Request(nodes, nil)))
	local.State, local.WriterTerm = streamingpb.LocalWALReplica_RW, proto.Int64(p.WriterTerm-1)
	require.NoError(t, c.Plan(t.Context(), writers, nodes, nodes, ready))
	require.True(t, proto.Equal(initial, c.Request(nodes, nil)), "RW at an old term cannot release the grant")
	local.WriterTerm = proto.Int64(p.WriterTerm)
	require.NoError(t, c.Plan(t.Context(), writers, nodes, nodes, ready))
	require.Error(t, delayed.Plan(t.Context(), writers, nodes, nodes, ready))
	require.Nil(t, delayed.Request(nodes, nil), "failed CAS invalidates the old broadcast")
	targets, confirmed := delayed.Writers(nodes, ready)
	require.EqualValues(t, 1, targets["p"])
	require.Contains(t, confirmed, "p")
	require.True(t, delayed.stale)
	require.Error(t, delayed.Plan(offline, writers, nodes, nodes, ready))
	require.Nil(t, delayed.Request(nodes, nil), "cannot broadcast until catalog reload succeeds")
	require.NoError(t, delayed.Plan(t.Context(), writers, nodes, nodes, ready))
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
	require.NoError(t, c.Plan(t.Context(), writers, nodes, nodes, reports))
	require.True(t, proto.Equal(latest, c.Request(nodes, nil)))
	// An old response from the designated writer cannot authorize reassignment.
	node := latest.Topologies[0].Members[0]
	reports[node.NodeId].Replicas = []*streamingpb.LocalWALReplica{{Pchannel: "p", WalReplicaId: node.WalReplicaId, State: streamingpb.LocalWALReplica_RO}}
	reports[2].Replicas = []*streamingpb.LocalWALReplica{{Pchannel: "p", WalReplicaId: writerMember.WalReplicaId, State: streamingpb.LocalWALReplica_RO}}
	reports[2].ObservedRevision--
	writers["p"] = 1
	require.NoError(t, c.Plan(t.Context(), writers, nodes, nodes, reports))
	require.True(t, proto.Equal(latest, c.Request(nodes, nil)))
	reports[2].ObservedRevision = revision
	require.NoError(t, c.Plan(t.Context(), writers, nodes, nodes, reports))
	renewed := c.Request(nodes, nil)
	require.Greater(t, renewed.Topologies[0].Revision, revision)
	require.Equal(t, node.WalReplicaId, renewed.Topologies[0].WriterReplicaId, "new policy selects node 1 after the terminal reader report")
	require.Equal(t, latest.Topologies[0].WriterTerm+1, renewed.Topologies[0].WriterTerm)
	require.NoError(t, c.Plan(t.Context(), writers, nodes, nodes, reports))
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
		require.NoError(t, c.Plan(t.Context(), writers, nodes, nodes, reports))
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
	require.ErrorIs(t, c.Plan(t.Context(), writers, nodes, nodes, reports), context.DeadlineExceeded)
	require.Same(t, initial, c.Request(nodes, nil).Topologies[0], "an allocation timeout cannot alter the published authority")
	c.allocate = allocate
	renewed := step()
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
		require.NoError(t, c.Plan(t.Context(), writers, nodes, nodes, reports))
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

type inventoryStream struct {
	streamingpb.StreamingNodeWALReplicaService_SyncWALReplicasClient
	ctx      context.Context
	requests chan *streamingpb.SyncWALReplicasRequest
	reports  chan *streamingpb.SyncWALReplicasResponse
	recvErr  error
}

func (s *inventoryStream) Send(req *streamingpb.SyncWALReplicasRequest) error {
	if s.recvErr != nil {
		return io.EOF
	}
	select {
	case s.requests <- req:
		return nil
	case <-s.ctx.Done():
		return s.ctx.Err()
	}
}

func (s *inventoryStream) Recv() (*streamingpb.SyncWALReplicasResponse, error) {
	select {
	case r := <-s.reports:
		return r, s.recvErr
	case <-s.ctx.Done():
		return nil, s.ctx.Err()
	}
}

func TestLegacyPeerInventory(t *testing.T) {
	paramtable.Init()
	for _, phase := range []string{"open", "recv"} {
		t.Run(phase, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := &Controller{desired: map[string]*streamingpb.WALReplicaTopology{"p": {
					Pchannel: "p", Revision: 1, WriterReplicaId: 10, WriterTerm: 2,
					Members: []*streamingpb.WALReplicaPlacement{{NodeId: 1, WalReplicaId: 10}},
				}}}
				requests := make(chan *streamingpb.SyncWALReplicasRequest, 1)
				reports := make(chan *streamingpb.SyncWALReplicasResponse, 1)
				legacyReply := make(chan *streamingpb.SyncWALReplicasResponse)
				legacyOpens := 0
				peers := NewPeers(func(ctx context.Context, id int64) (streamingpb.StreamingNodeWALReplicaService_SyncWALReplicasClient, error) {
					if id == 1 {
						return &inventoryStream{ctx: ctx, requests: requests, reports: reports}, nil
					}
					legacyOpens++
					err := merr.Wrap(status.Error(codes.Unimplemented, "unknown service"), "sync replicas")
					if phase == "open" {
						return nil, err
					}
					return &inventoryStream{ctx: ctx, reports: legacyReply, recvErr: err}, nil
				})
				defer peers.Close()
				live := map[int64]*types.StreamingNodeInfoWithResourceGroup{1: {}, 2: {}}
				peers.Broadcast(t.Context(), live, c)
				synctest.Wait()
				require.Empty(t, (<-requests).ConfirmedQueryMemberships)
				close(legacyReply)
				synctest.Wait()
				select {
				case <-peers.Changed():
				default:
					t.Fatal("unsupported peer did not wake the balancer")
				}
				require.Equal(t, map[int64]bool{2: true}, peers.Unsupported())
				clear(peers.Unsupported())
				reports <- &streamingpb.SyncWALReplicasResponse{ObservedRevision: 1}
				synctest.Wait()
				peers.Broadcast(t.Context(), live, c)
				synctest.Wait()
				require.Equal(t, []string{"p"}, (<-requests).ConfirmedQueryMemberships)
				require.Equal(t, 1, legacyOpens)
				delete(live, 2)
				peers.Broadcast(t.Context(), live, c)
				require.Empty(t, peers.Unsupported())
				live[2] = &types.StreamingNodeInfoWithResourceGroup{}
				peers.Broadcast(t.Context(), live, c)
				synctest.Wait()
				require.Equal(t, 2, legacyOpens)
			})
		})
	}
}
