package balancer_test

import (
	"context"
	"fmt"
	"path"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	catalogkv "github.com/milvus-io/milvus/internal/metastore/kv/streamingcoord"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/channel"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/client/manager"
	coretypes "github.com/milvus-io/milvus/internal/types"
	kvfactory "github.com/milvus-io/milvus/internal/util/dependency/kv"
	"github.com/milvus-io/milvus/internal/util/idalloc"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/internal/util/streamingutil/cchannel"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
)

type balanceIDs struct {
	idalloc.Allocator
	next atomic.Uint64
}

func (s *balanceIDs) Allocate(context.Context) (uint64, error) { return s.next.Add(1), nil }

type balanceNodes struct {
	manager.ManagerClient
	mu              sync.Mutex
	unreachable     atomic.Int64
	manualReady     atomic.Bool
	manualROReports atomic.Int64
	groups          map[int64]string
	firstWriter     *streamingpb.WALAdvertisement
	allowReports    chan struct{}
	firstSync       chan struct{}
	once            sync.Once
	notify          chan struct{}
}

func (n *balanceNodes) WatchNodeChanged(context.Context) (<-chan struct{}, error) {
	return n.notify, nil
}

func (n *balanceNodes) GetAllStreamingNodes(context.Context) (map[int64]*types.StreamingNodeInfoWithResourceGroup, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	nodes := map[int64]*types.StreamingNodeInfoWithResourceGroup{}
	for id, rg := range n.groups {
		nodes[id] = &types.StreamingNodeInfoWithResourceGroup{StreamingNodeInfo: types.StreamingNodeInfo{ServerID: id}, ResourceGroup: rg}
	}
	return nodes, nil
}

func (n *balanceNodes) CollectAllStatus(ctx context.Context, rg string) (map[int64]*types.StreamingNodeStatus, error) {
	nodes, _ := n.GetAllStreamingNodes(ctx)
	delete(nodes, n.unreachable.Load())
	selected := map[int64]*types.StreamingNodeStatus{}
	for id, node := range nodes {
		if node.ResourceGroup == rg {
			selected[id] = &types.StreamingNodeStatus{StreamingNodeInfo: node.StreamingNodeInfo}
		}
	}
	if len(selected) == 0 {
		for id, node := range nodes {
			selected[id] = &types.StreamingNodeStatus{StreamingNodeInfo: node.StreamingNodeInfo}
		}
	}
	return selected, nil
}

func (n *balanceNodes) sessions() map[string]*sessionutil.Session {
	n.mu.Lock()
	defer n.mu.Unlock()
	out := map[string]*sessionutil.Session{}
	for id, group := range n.groups {
		out[fmt.Sprint(id)] = &sessionutil.Session{SessionRaw: sessionutil.SessionRaw{ServerID: id, ServerLabels: map[string]string{sessionutil.LabelResourceGroup: group}}}
		if id == 1 && n.firstWriter != nil {
			out[fmt.Sprint(id)].WALReplicas = []*streamingpb.WALAdvertisement{n.firstWriter}
		}
	}
	return out
}

type balanceStream struct {
	streamingpb.StreamingNodeWALReplicaService_SyncWALReplicasClient
	ctx    context.Context
	id     int64
	nodes  *balanceNodes
	report chan *streamingpb.SyncWALReplicasResponse
}

func (s *balanceStream) Send(req *streamingpb.SyncWALReplicasRequest) error {
	response := &streamingpb.SyncWALReplicasResponse{}
	for _, t := range req.Topologies {
		response.ObservedRevision = max(response.ObservedRevision, t.Revision)
		for _, m := range t.Members {
			if m.NodeId != s.id {
				continue
			}
			local := &streamingpb.LocalWALReplica{Pchannel: t.Pchannel, WalReplicaId: m.WalReplicaId, State: streamingpb.LocalWALReplica_RO}
			if m.WalReplicaId == t.WriterReplicaId {
				local.State, local.WriterTerm = streamingpb.LocalWALReplica_RW, proto.Int64(t.WriterTerm)
			} else if s.id == 3 && t.Pchannel == "p" {
				local.QueryViewsReady = proto.Bool(s.nodes.manualReady.Load())
				s.nodes.manualROReports.Add(1)
			}
			response.Replicas = append(response.Replicas, local)
		}
	}
	s.nodes.once.Do(func() {
		first := req.Topologies[0]
		s.nodes.mu.Lock()
		s.nodes.firstWriter = &streamingpb.WALAdvertisement{Pchannel: first.Pchannel, WalReplicaId: first.WriterReplicaId, WriterTerm: proto.Int64(first.WriterTerm)}
		s.nodes.mu.Unlock()
		close(s.nodes.firstSync)
	})
	select {
	case <-s.nodes.allowReports:
	case <-s.ctx.Done():
		return s.ctx.Err()
	}
	select {
	case <-s.ctx.Done():
		return s.ctx.Err()
	case s.report <- response:
		return nil
	}
}

func (s *balanceStream) Recv() (*streamingpb.SyncWALReplicasResponse, error) {
	select {
	case <-s.ctx.Done():
		return nil, s.ctx.Err()
	case r := <-s.report:
		return r, nil
	}
}

type registeredSession struct{ *balanceTestSession }

func (s *registeredSession) GetRegisteredRevision() int64 { return 1 }

func TestBalanceReplicatedWALSessions(t *testing.T) {
	mockey.PatchConvey("balance uses Sync inventories even when advertisements disagree", t, func() {
		setupBalancerConfigSource(t)
		cfg := &paramtable.Get().StreamingCfg
		old := cfg.PrimaryResourceGroup.SwapTempValue("primary")
		defer cfg.PrimaryResourceGroup.SwapTempValue(old)
		channel.ResetStaticPChannelStatsManager()
		channel.RecoverPChannelStatsManager(nil)
		client, _ := kvfactory.GetEtcdAndPath()
		meta := etcdkv.NewEtcdKV(client, path.Join("test-wal-balancer", fmt.Sprint(time.Now().UnixNano())))
		defer func() { require.NoError(t, meta.RemoveWithPrefix(context.Background(), catalogkv.MetaPrefix)) }()
		stopCChannel := cchannel.Register(t.Context(), meta)
		defer stopCChannel()
		catalog := catalogkv.NewCataLog(meta)
		require.NoError(t, catalog.SaveVersion(t.Context(), &streamingpb.StreamingVersion{Version: channel.StreamingVersion300}))
		topologies := catalogkv.NewReplicaTopologyCatalog(meta)
		require.NoError(t, topologies.Save(t.Context(), nil, &streamingpb.WALReplicaTopology{Pchannel: "z-closed", Revision: 1, WriterTerm: 1}))
		var failSave, failReload atomic.Bool
		var reloadAttempts atomic.Int64
		mockey.Mock((*catalogkv.ReplicaTopologyCatalog).Save).When(func(_ *catalogkv.ReplicaTopologyCatalog, _ context.Context, _, next *streamingpb.WALReplicaTopology) bool {
			return failSave.Load() && next.Pchannel == "r"
		}).Return(context.DeadlineExceeded).Build()
		mockey.Mock((*catalogkv.ReplicaTopologyCatalog).List).When(func(_ *catalogkv.ReplicaTopologyCatalog, _ context.Context) bool {
			if failReload.Load() {
				reloadAttempts.Add(1)
				return true
			}
			return false
		}).Return(nil, context.DeadlineExceeded).Build()
		nodes := &balanceNodes{groups: map[int64]string{1: "primary", 2: "reader"}, allowReports: make(chan struct{}), firstSync: make(chan struct{}), notify: make(chan struct{})}
		mockey.Mock(idalloc.NewIDAllocator).Return(&balanceIDs{}).Build()
		mockey.Mock((*manager.WALReplicaClient).Sync).To(func(_ *manager.WALReplicaClient, ctx context.Context, id int64) (streamingpb.StreamingNodeWALReplicaService_SyncWALReplicasClient, error) {
			return &balanceStream{ctx: ctx, id: id, nodes: nodes, report: make(chan *streamingpb.SyncWALReplicasResponse, 1)}, nil
		}).Build()
		resource.InitForTest(resource.OptETCD(client), resource.OptSession(&registeredSession{&balanceTestSession{list: nodes.sessions}}), resource.OptStreamingCatalog(catalog), resource.OptTopologyCatalog(topologies), resource.OptMixCoordClient(syncutil.NewFuture[coretypes.MixCoordClient]()), resource.OptStreamingManagerClient(nodes))
		provider := newStaticChannelProvider("p")
		failReload.Store(true)
		_, err := balancer.RecoverBalancer(t.Context(), provider)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		failReload.Store(false)
		reloadAttempts.Store(0)
		b, err := balancer.RecoverBalancer(t.Context(), provider)
		require.NoError(t, err)
		defer b.Close()
		wait := func(name string, id int64) *streamingpb.WALReplicaTopology {
			var result *streamingpb.WALReplicaTopology
			require.Eventually(t, func() bool {
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				if b.Trigger(ctx) != nil {
					return false
				}
				r, e := b.GetLatestChannelAssignment()
				if e != nil {
					return false
				}
				for _, w := range r.Relations {
					if w.Channel.Name == name && w.Node.ServerID == id {
						topos, e := topologies.List(ctx)
						if e != nil {
							return false
						}
						result = topos[name]
						return result != nil && w.Channel.WALReplicaID == result.WriterReplicaId && w.Channel.Term == result.WriterTerm
					}
				}
				return false
			}, 12*time.Second, 20*time.Millisecond)
			return result
		}
		select {
		case <-nodes.firstSync:
		case <-time.After(12 * time.Second):
			t.Fatal("first topology was not sent")
		}
		// The first writer is already advertised. Pass a balance round while its report is held.
		require.NoError(t, b.Trigger(t.Context()))
		require.NoError(t, b.Trigger(t.Context()))
		assignment, err := b.GetLatestChannelAssignment()
		require.NoError(t, err)
		for _, rel := range assignment.Relations {
			require.NotEqual(t, "p", rel.Channel.Name)
		}
		writerID, ok := b.GetLatestWALLocated(t.Context(), "p")
		require.True(t, ok)
		require.EqualValues(t, 1, writerID)
		closedID, ok := b.GetLatestWALLocated(t.Context(), "z-closed")
		require.False(t, ok)
		require.Zero(t, closedID)
		close(nodes.allowReports)
		first := wait("p", 1)
		require.Len(t, first.Members, 2)
		// q persists before r fails. Until List recovers, keep p's confirmed
		// route and authorize q without broadcasting the partial plan.
		failReload.Store(true)
		failSave.Store(true)
		provider.ch <- []string{"q", "r"}
		require.Eventually(t, func() bool {
			_ = b.Trigger(t.Context())
			return reloadAttempts.Load() > 0
		}, 10*time.Second, 20*time.Millisecond)
		assignment, err = b.GetLatestChannelAssignment()
		require.NoError(t, err)
		var oldRoute bool
		for _, rel := range assignment.Relations {
			if rel.Channel.Name == "p" {
				oldRoute = rel.Node.ServerID == 1 && rel.Channel.Term == first.WriterTerm
			}
			require.NotEqual(t, "q", rel.Channel.Name)
		}
		require.True(t, oldRoute)
		id, ok := b.GetLatestWALLocated(t.Context(), "q")
		require.True(t, ok)
		require.EqualValues(t, 1, id)
		failSave.Store(false)
		failReload.Store(false)
		require.Equal(t, first.Revision, wait("p", 1).Revision)
		id, ok = b.GetLatestWALLocated(t.Context(), "p")
		require.True(t, ok)
		require.EqualValues(t, 1, id)
		wait("r", 1)
		wait("q", 1)
		// The health probe can fall back while the preferred group's writer
		// still has a live Session. Keep both WAL replica identities.
		nodes.unreachable.Store(1)
		fallback := wait("p", 2)
		require.Greater(t, fallback.WriterTerm, first.WriterTerm)
		require.Equal(t, first.Members, fallback.Members)
		nodes.unreachable.Store(0)
		require.Greater(t, wait("p", 1).WriterTerm, fallback.WriterTerm)
		cfg.PrimaryResourceGroup.SwapTempValue("reader")
		second := wait("p", 2)
		require.Greater(t, second.WriterTerm, first.WriterTerm)
		require.Equal(t, first.Members, second.Members)
		nodes.mu.Lock()
		delete(nodes.groups, 2)
		nodes.mu.Unlock()
		third := wait("p", 1)
		require.Greater(t, third.WriterTerm, second.WriterTerm)
		require.Equal(t, first.WriterReplicaId, third.WriterReplicaId)

		// The destination confirms a manual transfer even while the source advertisement is stale.
		auto := cfg.WALBalancerPolicyAllowRebalance.SwapTempValue("false")
		defer cfg.WALBalancerPolicyAllowRebalance.SwapTempValue(auto)
		nodes.mu.Lock()
		nodes.groups[3] = "primary"
		nodes.mu.Unlock()
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		startTransfer := func(ctx context.Context) <-chan error {
			result := make(chan error, 1)
			go func() {
				result <- b.TransferChannels(ctx, balancer.TransferChannelsRequest{
					SourceNodeID: 1, TargetNodeID: 3, ChannelName: "p",
				})
			}()
			return result
		}
		waitWarming := func() {
			t.Helper()
			baseline := nodes.manualROReports.Load()
			require.Eventually(t, func() bool {
				if b.Trigger(ctx) != nil {
					return false
				}
				return nodes.manualROReports.Load() >= baseline+3
			}, 5*time.Second, 20*time.Millisecond)
			current, err := topologies.Get(ctx, "p")
			require.NoError(t, err)
			require.Equal(t, third.WriterReplicaId, current.WriterReplicaId)
			require.Equal(t, third.WriterTerm, current.WriterTerm)
			require.Len(t, current.Members, 2)
		}
		canceled, stop := context.WithCancel(ctx)
		result := startTransfer(canceled)
		waitWarming()
		stop()
		require.ErrorIs(t, <-result, context.Canceled)
		require.Eventually(t, func() bool {
			if b.Trigger(ctx) != nil {
				return false
			}
			current, err := topologies.Get(ctx, "p")
			return err == nil && len(current.Members) == 1 && current.WriterReplicaId == third.WriterReplicaId
		}, 5*time.Second, 20*time.Millisecond, "canceled transfer releases its same-group RO")
		wait("p", 1)
		result = startTransfer(ctx)
		waitWarming()
		nodes.manualReady.Store(true)
		require.NoError(t, b.Trigger(ctx))
		require.NoError(t, <-result)
		require.Greater(t, wait("p", 3).WriterTerm, third.WriterTerm)
		close(provider.ch)
	})
}
