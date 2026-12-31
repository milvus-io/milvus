// Copyright 2026 LF AI & Data foundation
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package balancer_test

import (
	"context"
	"fmt"
	"path"
	"slices"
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
	"github.com/milvus-io/milvus/internal/streamingcoord/server/service/discover"
	"github.com/milvus-io/milvus/internal/streamingnode/client/manager"
	coretypes "github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/internal/util/idalloc"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/internal/util/streamingutil/cchannel"
	"github.com/milvus-io/milvus/internal/util/streamingutil/util"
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
	mu           sync.Mutex
	unreachable  atomic.Int64
	groups       map[int64]string
	legacy       map[int64]bool
	holdWriter   atomic.Bool
	preparing    atomic.Int64
	firstWriter  *streamingpb.WALAdvertisement
	allowReports chan struct{}
	firstSync    chan struct{}
	confirmed    atomic.Int64
	once         sync.Once
	notify       chan struct{}
	onSync       func(int64, *streamingpb.SyncWALReplicasRequest)
}

func (n *balanceNodes) WatchNodeChanged(context.Context) (<-chan struct{}, error) {
	return n.notify, nil
}

func (n *balanceNodes) version(id int64) string {
	if n.legacy[id] {
		return "3.0.8"
	}
	return "3.1.0-beta"
}

func (n *balanceNodes) GetAllStreamingNodes(context.Context) (map[int64]*types.StreamingNodeInfoWithResourceGroup, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	nodes := map[int64]*types.StreamingNodeInfoWithResourceGroup{}
	for id, rg := range n.groups {
		nodes[id] = &types.StreamingNodeInfoWithResourceGroup{StreamingNodeInfo: types.StreamingNodeInfo{ServerID: id}, ResourceGroup: rg, Version: n.version(id)}
	}
	return nodes, nil
}

func (n *balanceNodes) CollectAllStatus(ctx context.Context, rg string) (map[int64]*types.StreamingNodeStatus, error) {
	nodes, _ := n.GetAllStreamingNodes(ctx)
	delete(nodes, n.unreachable.Load())
	// Probe one group at a time, preferring larger groups and then higher IDs.
	byGroup := make(map[string]map[int64]*types.StreamingNodeStatus)
	maxID := make(map[string]int64)
	capable := make(map[string]bool)
	for id, node := range nodes {
		group := node.ResourceGroup
		if rg == "" {
			group = ""
		}
		if byGroup[group] == nil {
			byGroup[group] = make(map[int64]*types.StreamingNodeStatus)
		}
		byGroup[group][id] = &types.StreamingNodeStatus{StreamingNodeInfo: node.StreamingNodeInfo}
		maxID[group] = max(maxID[group], id)
		capable[group] = capable[group] || util.IsWALReplicaCapableVersion(node.Version)
	}
	if selected := byGroup[rg]; len(selected) != 0 {
		return selected, nil
	}
	var best string
	for group, members := range byGroup {
		if capable[group] != capable[best] {
			if capable[group] {
				best = group
			}
			continue
		}
		if len(members) > len(byGroup[best]) || len(members) == len(byGroup[best]) && maxID[group] > maxID[best] {
			best = group
		}
	}
	return byGroup[best], nil
}

func (n *balanceNodes) sessions() map[string]*sessionutil.Session {
	n.mu.Lock()
	defer n.mu.Unlock()
	out := map[string]*sessionutil.Session{}
	for id, group := range n.groups {
		out[fmt.Sprint(id)] = &sessionutil.Session{SessionRaw: sessionutil.SessionRaw{Version: n.version(id), ServerID: id, ServerLabels: map[string]string{sessionutil.LabelResourceGroup: group}}}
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
	if s.nodes.onSync != nil {
		s.nodes.onSync(s.id, req)
	}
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
				if t.Pchannel == "p0" && s.nodes.holdWriter.Load() {
					local.State, local.WriterTerm = streamingpb.LocalWALReplica_PREPARING, nil
					s.nodes.preparing.Add(1)
				}
			}
			response.Replicas = append(response.Replicas, local)
		}
	}
	if s.id == 1 && slices.Contains(req.ConfirmedQueryMemberships, "p") {
		s.nodes.confirmed.Store(response.ObservedRevision)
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
		client := setupBalancerConfigSource(t)
		cfg := &paramtable.Get().StreamingCfg
		old := cfg.PrimaryResourceGroup.SwapTempValue("primary")
		defer cfg.PrimaryResourceGroup.SwapTempValue(old)
		channel.ResetStaticPChannelStatsManager()
		channel.RecoverPChannelStatsManager(nil)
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
		// Wait until node 1 has reported its RO for the full revision. Replace
		// node 2 with a cold registration in the preferred group in one step.
		revision := max(second.Revision, wait("q", 2).Revision, wait("r", 2).Revision)
		require.Eventually(t, func() bool {
			return nodes.confirmed.Load() >= revision
		}, 10*time.Second, 20*time.Millisecond)
		nodes.mu.Lock()
		delete(nodes.groups, 2)
		nodes.groups[4] = "reader"
		nodes.mu.Unlock()
		// One term for the warm reader, then another for policy-driven handoff.
		restored := wait("p", 4)
		require.Equal(t, second.WriterTerm+2, restored.WriterTerm)
		require.Equal(t, first.WriterReplicaId, restored.Members[0].WalReplicaId)
		// RG A (reader) loses its writer. RG B has two healthy legacy SNs,
		// but only RG C (primary) can promote its existing RO.
		require.Eventually(t, func() bool {
			return nodes.confirmed.Load() >= restored.Revision
		}, 10*time.Second, 20*time.Millisecond)
		nodes.mu.Lock()
		nodes.legacy = map[int64]bool{5: true, 6: true}
		nodes.groups[5], nodes.groups[6] = "blue", "blue"
		nodes.mu.Unlock()
		require.Equal(t, restored.WriterTerm, wait("p", 4).WriterTerm)
		nodes.mu.Lock()
		delete(nodes.groups, 4)
		nodes.mu.Unlock()
		third := wait("p", 1)
		require.Equal(t, restored.WriterTerm+1, third.WriterTerm)
		require.Equal(t, restored.Members[0].WalReplicaId, third.WriterReplicaId)
		require.Len(t, third.Members, 1)
		require.Equal(t, first.WriterReplicaId, third.WriterReplicaId)

		// The destination confirms a manual transfer even while the source advertisement is stale.
		auto := cfg.WALBalancerPolicyAllowRebalance.SwapTempValue("false")
		defer cfg.WALBalancerPolicyAllowRebalance.SwapTempValue(auto)
		nodes.mu.Lock()
		nodes.groups[3] = "primary"
		nodes.mu.Unlock()
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		require.NoError(t, b.TransferChannels(ctx, balancer.TransferChannelsRequest{
			SourceNodeID: 1, TargetNodeID: 3, ChannelName: "p",
		}))
		require.Greater(t, wait("p", 3).WriterTerm, third.WriterTerm)
		close(provider.ch)
	})
}

type switchPrimaryKey struct{}

type upgradeNodes struct {
	*balanceNodes
	removeStarted          chan types.PChannelInfoAssigned
	release                chan struct{}
	drained                atomic.Bool
	unsafeOpen, legacySync atomic.Bool
}

func (n *upgradeNodes) GetAllStreamingNodes(ctx context.Context) (map[int64]*types.StreamingNodeInfoWithResourceGroup, error) {
	// Switch inside the serialized request, before automatic balance can act.
	if ctx.Value(switchPrimaryKey{}) != nil {
		paramtable.Get().StreamingCfg.PrimaryResourceGroup.SwapTempValue("green")
	}
	return n.balanceNodes.GetAllStreamingNodes(ctx)
}

func (n *upgradeNodes) Remove(ctx context.Context, route types.PChannelInfoAssigned) error {
	select {
	case n.removeStarted <- route:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-n.release:
		n.drained.Store(true)
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type assignmentCapture struct {
	streamingpb.StreamingCoordAssignmentService_AssignmentDiscoverServer
	ctx  context.Context
	full *streamingpb.FullStreamingNodeAssignmentWithVersion
}

func (s *assignmentCapture) Context() context.Context { return s.ctx }
func (s *assignmentCapture) Recv() (*streamingpb.AssignmentDiscoverRequest, error) {
	<-s.ctx.Done()
	return nil, s.ctx.Err()
}

func (s *assignmentCapture) Send(response *streamingpb.AssignmentDiscoverResponse) error {
	s.full = response.GetFullAssignment()
	return context.Canceled
}

func TestMixedVersionWALHandoff(t *testing.T) {
	for _, tc := range []struct {
		name          string
		manual, leave bool
		want          int64
	}{
		{name: "primary switch", want: 2},
		{name: "manual target survives drain", manual: true, want: 3},
		{name: "manual target disappears", manual: true, leave: true, want: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mockey.PatchConvey("legacy owner remains until a green target is selected", t, func() {
				ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
				defer cancel()
				b, nodes, topologies := setupMixedVersionBalancer(t, ctx, "p")
				defer b.Close()
				waitWriter := func(id, term int64) {
					t.Helper()
					require.Eventually(t, func() bool {
						if b.Trigger(ctx) != nil {
							return false
						}
						state, err := b.GetLatestChannelAssignment()
						return err == nil && len(state.Relations) == 1 && state.Relations[0].Node.ServerID == id && state.Relations[0].Channel.Term == term
					}, 5*time.Second, 10*time.Millisecond)
				}
				waitWriter(1, 7)
				require.NoError(t, b.ConfirmPrimaryResourceGroupReady(ctx))
				streamCtx, stopStream := context.WithCancel(ctx)
				capture := &assignmentCapture{ctx: streamCtx}
				require.ErrorIs(t, discover.NewAssignmentDiscoverServer(b, capture).Execute(), context.Canceled)
				stopStream()
				require.Len(t, capture.full.GetAssignments(), 1)
				blue := capture.full.Assignments[0]
				require.EqualValues(t, 1, blue.Node.ServerId)
				require.Len(t, blue.Channels, 1)
				require.Equal(t, "p", blue.Channels[0].Name)
				require.EqualValues(t, 7, blue.Channels[0].Term)
				require.Equal(t, streamingpb.PChannelAccessMode_PCHANNEL_ACCESS_READWRITE, blue.Channels[0].AccessMode)
				nodes.mu.Lock()
				nodes.groups[2], nodes.groups[3] = "green", "green"
				nodes.mu.Unlock()
				require.NoError(t, b.Trigger(ctx))
				select {
				case <-nodes.firstSync:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				waitWriter(1, 7)
				require.ErrorContains(t, b.TransferChannels(ctx, balancer.TransferChannelsRequest{SourceNodeID: 2, TargetNodeID: 1}), "3.1.0-beta")
				req := balancer.TransferChannelsRequest{SourceNodeID: 1, TargetNodeID: 3, ChannelName: "p"}
				require.ErrorContains(t, b.TransferChannels(ctx, req), "no eligible destination")
				require.Empty(t, nodes.removeStarted)
				before, err := topologies.Get(ctx, "p")
				require.NoError(t, err)
				require.EqualValues(t, 1, before.Revision)
				require.Len(t, before.Members, 1)
				result := make(chan error, 1)
				transferCtx, stopTransfer := context.WithCancel(context.WithValue(ctx, switchPrimaryKey{}, true))
				defer stopTransfer()
				if tc.manual {
					go func() { result <- b.TransferChannels(transferCtx, req) }()
				} else {
					paramtable.Get().StreamingCfg.PrimaryResourceGroup.SwapTempValue("green")
					require.NoError(t, b.Trigger(ctx))
				}
				select {
				case a := <-nodes.removeStarted:
					require.EqualValues(t, 1, a.Node.ServerID)
					require.Greater(t, a.Channel.Term, before.WriterTerm)
				case err := <-result:
					t.Fatalf("transfer returned before drain: %v", err)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				view, err := b.GetLatestChannelAssignment()
				require.NoError(t, err)
				require.Empty(t, view.Relations)
				require.ErrorContains(t, b.ConfirmPrimaryResourceGroupReady(ctx), "no confirmed writer")
				empty, err := topologies.Get(ctx, "p")
				require.NoError(t, err)
				require.Empty(t, empty.Members)
				require.Zero(t, empty.WriterReplicaId)
				require.EqualValues(t, 7, empty.WriterTerm)
				if tc.leave {
					nodes.mu.Lock()
					delete(nodes.groups, 3)
					nodes.mu.Unlock()
					require.NoError(t, b.Trigger(ctx))
					require.NoError(t, b.Trigger(ctx))
				}
				close(nodes.release)
				waitWriter(tc.want, 8)
				if tc.manual {
					if tc.leave {
						stopTransfer()
						require.ErrorIs(t, <-result, context.Canceled)
					} else {
						require.NoError(t, <-result)
					}
				}
				require.NoError(t, b.ConfirmPrimaryResourceGroupReady(ctx))
				opened, err := topologies.Get(ctx, "p")
				require.NoError(t, err)
				require.Len(t, opened.Members, 1)
				require.Equal(t, tc.want, opened.Members[0].NodeId)
				require.NotEqual(t, before.WriterReplicaId, opened.WriterReplicaId)
				require.EqualValues(t, 8, opened.WriterTerm)
				require.False(t, nodes.unsafeOpen.Load())
				require.False(t, nodes.legacySync.Load())
			})
		})
	}
}

func setupMixedVersionBalancer(t *testing.T, ctx context.Context, names ...string) (balancer.Balancer, *upgradeNodes, *catalogkv.ReplicaTopologyCatalog) {
	t.Helper()
	client := setupBalancerConfigSource(t)
	cfg := &paramtable.Get().StreamingCfg
	cfg.PrimaryResourceGroup.SwapTempValue("blue")
	cfg.WALBalancerPolicyAllowRebalance.SwapTempValue("false")
	channel.ResetStaticPChannelStatsManager()
	channel.RecoverPChannelStatsManager(nil)
	meta := etcdkv.NewEtcdKV(client, path.Join("test-wal-upgrade", fmt.Sprint(time.Now().UnixNano())))
	t.Cleanup(func() { require.NoError(t, meta.RemoveWithPrefix(context.Background(), catalogkv.MetaPrefix)) })
	stop := cchannel.Register(ctx, meta)
	t.Cleanup(stop)
	catalog := catalogkv.NewCataLog(meta)
	require.NoError(t, catalog.SaveVersion(ctx, &streamingpb.StreamingVersion{Version: channel.StreamingVersion300}))
	var metas []*streamingpb.PChannelMeta
	for _, name := range names {
		metas = append(metas, &streamingpb.PChannelMeta{
			Channel: &streamingpb.PChannelInfo{Name: name, Term: 7}, State: streamingpb.PChannelMetaState_PCHANNEL_META_STATE_ASSIGNED,
			Node: &streamingpb.StreamingNodeInfo{ServerId: 1},
		})
	}
	require.NoError(t, catalog.SavePChannels(ctx, metas))
	topologies := catalogkv.NewReplicaTopologyCatalog(meta)
	ids := &balanceIDs{}
	ids.next.Store(100)
	require.NoError(t, topologies.MigrateLegacyPChannels(ctx))
	nodes := &upgradeNodes{
		balanceNodes:  &balanceNodes{groups: map[int64]string{1: "blue"}, legacy: map[int64]bool{1: true}, allowReports: make(chan struct{}), firstSync: make(chan struct{}), notify: make(chan struct{})},
		removeStarted: make(chan types.PChannelInfoAssigned, 1), release: make(chan struct{}),
	}
	close(nodes.allowReports)
	nodes.onSync = func(id int64, req *streamingpb.SyncWALReplicasRequest) {
		for _, top := range req.Topologies {
			for _, m := range top.Members {
				if m.NodeId == id && !nodes.drained.Load() {
					nodes.unsafeOpen.Store(true)
				}
			}
		}
	}
	mockey.Mock(idalloc.NewIDAllocator).Return(ids).Build()
	mockey.Mock((*manager.WALReplicaClient).Sync).To(func(_ *manager.WALReplicaClient, ctx context.Context, id int64) (streamingpb.StreamingNodeWALReplicaService_SyncWALReplicasClient, error) {
		if id == 1 {
			nodes.legacySync.Store(true)
			return nil, context.Canceled
		}
		return &balanceStream{ctx: ctx, id: id, nodes: nodes.balanceNodes, report: make(chan *streamingpb.SyncWALReplicasResponse, 1)}, nil
	}).Build()
	resource.InitForTest(resource.OptETCD(client), resource.OptSession(&registeredSession{&balanceTestSession{list: nodes.sessions}}),
		resource.OptStreamingCatalog(catalog), resource.OptTopologyCatalog(topologies), resource.OptMixCoordClient(syncutil.NewFuture[coretypes.MixCoordClient]()), resource.OptStreamingManagerClient(nodes))
	b, err := balancer.RecoverBalancer(ctx, newStaticChannelProvider(names...))
	require.NoError(t, err)

	return b, nodes, topologies
}

func TestManualTransferAllLegacyChannels(t *testing.T) {
	t.Run("wait for RW", func(t *testing.T) { transferLegacyChannels(t, false) })
	t.Run("source exits while queued", func(t *testing.T) { transferLegacyChannels(t, true) })
}

func transferLegacyChannels(t *testing.T, sourceLeaves bool) {
	mockey.PatchConvey("queued and draining writers retain their explicit target", t, func() {
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()
		names := []string{"p0", "p1", "p2"}
		b, nodes, catalog := setupMixedVersionBalancer(t, ctx, names...)
		defer b.Close()
		nodes.mu.Lock()
		nodes.groups[2], nodes.groups[3] = "green", "green"
		nodes.mu.Unlock()
		require.Eventually(t, func() bool {
			if b.Trigger(ctx) != nil {
				return false
			}
			state, err := b.GetLatestChannelAssignment()
			return err == nil && len(state.Relations) == len(names)
		}, 5*time.Second, 10*time.Millisecond)

		nodes.holdWriter.Store(!sourceLeaves)
		result := make(chan error, 1)
		go func() {
			result <- b.TransferChannels(context.WithValue(ctx, switchPrimaryKey{}, true),
				balancer.TransferChannelsRequest{SourceNodeID: 1, TargetNodeID: 3})
		}()
		for i, name := range names {
			if i == 1 {
				// Repeated Sync attempts report PREPARING for p0. The next
				// legacy writer must retain both its grant and serving route.
				require.Eventually(t, func() bool {
					if b.Trigger(ctx) != nil || nodes.preparing.Load() < 2 {
						return false
					}
					state, err := b.GetLatestChannelAssignment()
					return err == nil && len(state.Relations) == 2 && slices.ContainsFunc(state.Relations, func(r types.PChannelInfoAssigned) bool {
						return r.Channel.Name == "p1" && r.Node.ServerID == 1 && r.Channel.Term == 7
					})
				}, 5*time.Second, 10*time.Millisecond)
				queued, err := catalog.Get(ctx, "p1")
				require.NoError(t, err)
				require.EqualValues(t, 1, queued.Revision)
				require.Empty(t, nodes.removeStarted)
				nodes.holdWriter.Store(false)
				require.NoError(t, b.Trigger(ctx))
			}
			select {
			case route := <-nodes.removeStarted:
				require.Equal(t, name, route.Channel.Name)
				require.EqualValues(t, 1, route.Node.ServerID)
			case err := <-result:
				t.Fatalf("transfer finished before draining %s: %v", name, err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			require.NoError(t, b.Trigger(ctx))
			tops, err := catalog.List(ctx)
			require.NoError(t, err)
			for j, other := range names {
				top := tops[other]
				switch {
				case j < i:
					require.Len(t, top.Members, 1)
					require.EqualValues(t, 3, top.Members[0].NodeId)
					require.EqualValues(t, 8, top.WriterTerm)
				case j == i:
					require.Empty(t, top.Members)
				default:
					require.Len(t, top.Members, 1)
					require.EqualValues(t, 1, top.Members[0].NodeId)
					require.EqualValues(t, 1, top.Revision)
				}
			}
			if sourceLeaves {
				// p0 is draining and p1/p2 are still queued on the old source.
				// Without their pins, normal balancing splits them between 2 and 3.
				nodes.mu.Lock()
				delete(nodes.groups, 1)
				nodes.mu.Unlock()
				require.NoError(t, b.Trigger(ctx))
				break
			}
			select {
			case nodes.release <- struct{}{}:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
		require.NoError(t, <-result)
		state, err := b.GetLatestChannelAssignment()
		require.NoError(t, err)
		require.Len(t, state.Relations, len(names))
		for _, route := range state.Relations {
			require.EqualValues(t, 3, route.Node.ServerID)
			require.EqualValues(t, 8, route.Channel.Term)
		}
	})
}
