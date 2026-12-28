// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package datacoord

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/client/v3/milvusclient"
	"github.com/milvus-io/milvus/internal/cdc/cluster"
	"github.com/milvus-io/milvus/internal/datacoord/bulkimport"
	"github.com/milvus-io/milvus/internal/datacoord/ddl"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestShardSplitTopologyBindsPeerOrderAndChannelMapping(t *testing.T) {
	cfg := &commonpb.ReplicateConfiguration{
		Clusters: []*commonpb.MilvusCluster{
			{ClusterId: "p", Pchannels: []string{"p1", "p2"}},
			{ClusterId: "s", Pchannels: []string{"s1", "s2"}},
		},
		CrossClusterTopology: []*commonpb.CrossClusterTopology{{SourceClusterId: "p", TargetClusterId: "s"}},
	}
	version, err := shardSplitTopologyVersion(cfg)
	require.NoError(t, err)
	require.NotZero(t, version)

	changed := proto.CloneOf(cfg)
	changed.Clusters[0].ConnectionParam = &commonpb.ConnectionParam{Uri: "changed"}
	changed.Clusters[0], changed.Clusters[1] = changed.Clusters[1], changed.Clusters[0]
	got, err := shardSplitTopologyVersion(changed)
	require.NoError(t, err)
	require.Equal(t, version, got)

	changed.Clusters[0].Pchannels = []string{"s2", "s1"}
	got, err = shardSplitTopologyVersion(changed)
	require.NoError(t, err)
	require.NotEqual(t, version, got)

	got, err = shardSplitTopologyVersion(nil)
	require.NoError(t, err)
	require.Zero(t, got)
}

// Serve a real TCP gRPC endpoint so CDC authentication, the SDK handshake,
// metric serialization and exact proof identity are exercised together.
type splitPeerEndpoint struct {
	milvuspb.UnimplementedMilvusServiceServer
	connectFn func()
	query     func(gjson.Result) shardSplitPeerProof
	statusFn  func() *commonpb.Status
	rpcErrFn  func() error
}

func (p *splitPeerEndpoint) Connect(ctx context.Context, req *milvuspb.ConnectRequest) (*milvuspb.ConnectResponse, error) {
	if p.connectFn != nil {
		p.connectFn()
	}
	return p.UnimplementedMilvusServiceServer.Connect(ctx, req)
}

func (p *splitPeerEndpoint) GetMetrics(_ context.Context, req *milvuspb.GetMetricsRequest) (*milvuspb.GetMetricsResponse, error) {
	if p.rpcErrFn != nil {
		if err := p.rpcErrFn(); err != nil {
			return nil, err
		}
	}
	if p.statusFn != nil {
		if st := p.statusFn(); st != nil {
			return &milvuspb.GetMetricsResponse{Status: st}, nil
		}
	}
	q := gjson.Parse(req.GetRequest())
	body, err := json.Marshal(p.query(q))
	if err != nil {
		return nil, err
	}
	return &milvuspb.GetMetricsResponse{Status: merr.Success(), Response: string(body)}, nil
}

func TestSplitPreconditionRequiresEachStandbyAndTheExactTask(t *testing.T) {
	primary := Params.CommonCfg.ClusterPrefix.GetValue()
	cfg := &commonpb.ReplicateConfiguration{Clusters: []*commonpb.MilvusCluster{{ClusterId: primary, Pchannels: []string{"p0"}}}}
	var failure atomic.Bool
	for _, id := range []string{"peerA", "peerB"} {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		srv := grpc.NewServer()
		milvuspb.RegisterMilvusServiceServer(srv, &splitPeerEndpoint{query: func(q gjson.Result) shardSplitPeerProof {
			want := shardSplitPeerProof{Cluster: id, Collection: 31, Task: 9, Topology: q.Get("topology").Uint(), Source: id + "_31v0", PrewarmReady: true, Ready: true}
			if q.Get("collection_id").Int() != 31 || q.Get("task_id").Int() != 9 || q.Get("source_vchannel").String() != want.Source || q.Get(metricsinfo.MetricRequestProcessInRoleKey).String() != typeutil.DataCoordRole {
				return shardSplitPeerProof{}
			}
			if id == "peerB" && failure.Load() {
				want.Task++
			}
			return want
		}})
		go func() { _ = srv.Serve(lis) }()
		t.Cleanup(srv.Stop)
		cfg.Clusters = append(cfg.Clusters, &commonpb.MilvusCluster{ClusterId: id, Pchannels: []string{id}, ConnectionParam: &commonpb.ConnectionParam{Uri: lis.Addr().String()}})
		cfg.CrossClusterTopology = append(cfg.CrossClusterTopology, &commonpb.CrossClusterTopology{SourceClusterId: primary, TargetClusterId: id})
	}
	var current *commonpb.ReplicateConfiguration
	get := mockey.Mock(ddl.GetReplicationTopology).To(func(context.Context) (*commonpb.ReplicateConfiguration, error) { return current, nil }).Build()
	defer get.UnPatch()
	s := &Server{}
	t.Cleanup(s.closeSplitPeerClients)
	task := &datapb.ShardSplitTaskInfo{TaskId: 9, CollectionId: 31, SourceVchannel: "p0_31v0"}
	ready, err := s.CheckShardSplitSecondaries(t.Context(), task)
	require.NoError(t, err)
	require.True(t, ready)

	current = cfg
	ready, err = s.CheckShardSplitSecondaries(t.Context(), task)
	require.NoError(t, err)
	require.True(t, ready)

	failure.Store(true)
	ready, err = s.CheckShardSplitSecondaries(t.Context(), task)
	require.Error(t, err)
	require.False(t, ready)

	task.SourceVchannel = "unmapped_31v0"
	ready, err = s.CheckShardSplitSecondaries(t.Context(), task)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	require.False(t, ready)

	task.SourceVchannel = "missing"
	ready, err = s.CheckShardSplitSecondaries(t.Context(), task)
	require.Error(t, err)
	require.False(t, ready)
}

func TestSplitPreconditionContinuesAcrossMidSplitSwitchOverAndSecondaryDetach(t *testing.T) {
	ctx := t.Context()
	local := Params.CommonCfg.ClusterPrefix.GetValue()

	// Start two standby endpoints: peerA (former primary after SwitchOver) and peerB (later detached).
	var peerATopo atomic.Uint64
	var peerAReady atomic.Bool
	startPeer := func(id string, readyFn func(gjson.Result) bool) string {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		srv := grpc.NewServer()
		milvuspb.RegisterMilvusServiceServer(srv, &splitPeerEndpoint{query: func(q gjson.Result) shardSplitPeerProof {
			if !readyFn(q) {
				return shardSplitPeerProof{Cluster: id}
			}
			return shardSplitPeerProof{
				Cluster:      id,
				Topology:     q.Get("topology").Uint(),
				Collection:   31,
				Task:         9,
				Source:       id + "_31v0",
				PrewarmReady: true,
				Ready:        true,
			}
		}})
		go func() { _ = srv.Serve(lis) }()
		t.Cleanup(srv.Stop)
		return lis.Addr().String()
	}

	peerAUri := startPeer("peerA", func(q gjson.Result) bool {
		return peerAReady.Load() && q.Get("topology").Uint() == peerATopo.Load() && q.Get("source_vchannel").String() == "peerA_31v0"
	})
	peerBUri := startPeer("peerB", func(gjson.Result) bool { return false })

	// 1. Before SwitchOver: local is secondary of peerA -> local cannot authorize cutover.
	var current *commonpb.ReplicateConfiguration
	get := mockey.Mock(ddl.GetReplicationTopology).To(func(context.Context) (*commonpb.ReplicateConfiguration, error) {
		return current, nil
	}).Build()
	defer get.UnPatch()

	current = &commonpb.ReplicateConfiguration{
		Clusters: []*commonpb.MilvusCluster{
			{ClusterId: "peerA", Pchannels: []string{"peerA"}, ConnectionParam: &commonpb.ConnectionParam{Uri: peerAUri}},
			{ClusterId: local, Pchannels: []string{"p0"}},
		},
		CrossClusterTopology: []*commonpb.CrossClusterTopology{{SourceClusterId: "peerA", TargetClusterId: local}},
	}
	s := &Server{}
	t.Cleanup(s.closeSplitPeerClients)
	task := &datapb.ShardSplitTaskInfo{TaskId: 9, CollectionId: 31, SourceVchannel: "p0_31v0", State: datapb.ShardSplitTaskState_ShardSplitPrewarming}
	ready, err := s.CheckShardSplitSecondaries(ctx, task)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	require.False(t, ready)

	// 2. Mid-split SwitchOver promotes local to primary with secondaries {peerA, peerB}.
	current = &commonpb.ReplicateConfiguration{
		Clusters: []*commonpb.MilvusCluster{
			{ClusterId: local, Pchannels: []string{"p0"}},
			{ClusterId: "peerA", Pchannels: []string{"peerA"}, ConnectionParam: &commonpb.ConnectionParam{Uri: peerAUri}},
			{ClusterId: "peerB", Pchannels: []string{"peerB"}, ConnectionParam: &commonpb.ConnectionParam{Uri: peerBUri}},
		},
		CrossClusterTopology: []*commonpb.CrossClusterTopology{
			{SourceClusterId: local, TargetClusterId: "peerA"},
			{SourceClusterId: local, TargetClusterId: "peerB"},
		},
	}
	vWithB, err := shardSplitTopologyVersion(current)
	require.NoError(t, err)
	peerATopo.Store(vWithB)
	peerAReady.Store(true)
	// Blocked while peerB has not confirmed split 9.
	ready, err = s.CheckShardSplitSecondaries(ctx, task)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	require.False(t, ready)

	// 3. AlterReplicateConfig detaches peerB mid-split (leaving local -> peerA).
	current = &commonpb.ReplicateConfiguration{
		Clusters: []*commonpb.MilvusCluster{
			{ClusterId: local, Pchannels: []string{"p0"}},
			{ClusterId: "peerA", Pchannels: []string{"peerA"}, ConnectionParam: &commonpb.ConnectionParam{Uri: peerAUri}},
		},
		CrossClusterTopology: []*commonpb.CrossClusterTopology{
			{SourceClusterId: local, TargetClusterId: "peerA"},
		},
	}
	// While peerA still observes the pre-detach topology version, cutover waits until peerA converges.
	ready, err = s.CheckShardSplitSecondaries(ctx, task)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	require.False(t, ready)

	vDetached, err := shardSplitTopologyVersion(current)
	require.NoError(t, err)
	peerATopo.Store(vDetached)
	ready, err = s.CheckShardSplitSecondaries(ctx, task)
	require.NoError(t, err)
	require.True(t, ready)
}

func TestLocalStandbyProofUsesActiveTaskAndWarmState(t *testing.T) {
	s, task, views, _ := splitFixture(t)
	local := Params.CommonCfg.ClusterPrefix.GetValue()
	cfg := &commonpb.ReplicateConfiguration{
		Clusters: []*commonpb.MilvusCluster{
			{ClusterId: "other", Pchannels: []string{"q0", "q1"}},
			{ClusterId: local, Pchannels: []string{"p0", "p1"}},
		},
		CrossClusterTopology: []*commonpb.CrossClusterTopology{{SourceClusterId: "other", TargetClusterId: local}},
	}
	var topologyErr error
	get := mockey.Mock(ddl.GetReplicationTopology).To(func(context.Context) (*commonpb.ReplicateConfiguration, error) {
		return cfg, topologyErr
	}).Build()
	defer get.UnPatch()

	v, err := s.ShardSplitTopology(t.Context())
	require.NoError(t, err)
	task.State = datapb.ShardSplitTaskState_ShardSplitPrewarming
	require.NoError(t, s.meta.SaveShardSplitTask(t.Context(), nil, task))

	request := func(id int64, reqTopology uint64) shardSplitPeerProof {
		query := map[string]any{"collection_id": task.CollectionId, "task_id": id, "source_vchannel": task.SourceVchannel, "topology": reqTopology}
		raw, err := json.Marshal(query)
		require.NoError(t, err)
		out, err := s.shardSplitPeerReadiness(t.Context(), nil, gjson.ParseBytes(raw))
		require.NoError(t, err)
		var got shardSplitPeerProof
		require.NoError(t, json.Unmarshal([]byte(out), &got))
		return got
	}
	require.False(t, request(task.TaskId+1, v).Ready)
	require.True(t, request(task.TaskId, v).Ready)
	ready, err := s.CheckShardSplitSecondaries(t.Context(), task)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	require.False(t, ready, "a secondary cannot authorize the primary fence")

	// Divergent live PChannel order produces a different topology version and rejects readiness.
	swapped := proto.CloneOf(cfg)
	swapped.Clusters[0].Pchannels = []string{"q1", "q0"}
	swappedVersion, err := shardSplitTopologyVersion(swapped)
	require.NoError(t, err)
	require.False(t, request(task.TaskId, swappedVersion).Ready)

	views.loaded = true
	require.False(t, request(task.TaskId, v).Ready)
	views.loaded = false

	edge := cfg.CrossClusterTopology[0]
	edge.SourceClusterId, edge.TargetClusterId = edge.TargetClusterId, edge.SourceClusterId
	promotedVersion, err := shardSplitTopologyVersion(cfg)
	require.NoError(t, err)
	require.False(t, request(task.TaskId, promotedVersion).Ready, "a promoted site cannot issue a standby proof")

	topologyErr = merr.ErrServiceNotReady
	_, err = s.ShardSplitTopology(t.Context())
	require.ErrorIs(t, err, topologyErr)
	_, err = s.shardSplitPeerReadiness(t.Context(), nil, gjson.Parse("{}"))
	require.ErrorIs(t, err, topologyErr)
	ready, err = s.CheckShardSplitSecondaries(t.Context(), task)
	require.ErrorIs(t, err, topologyErr)
	require.False(t, ready)

	cfg, topologyErr = nil, nil
	_, err = s.shardSplitPeerReadiness(t.Context(), nil, gjson.Parse("{}"))
	require.Error(t, err)
}

func TestSplitPeerProbeRequiresAnAuthenticatedSuccessfulMetricsRPC(t *testing.T) {
	const token = "fixture-peer-token"
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	var response atomic.Pointer[milvuspb.GetMetricsResponse]
	wire := grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		md, _ := metadata.FromIncomingContext(ctx)
		keys := md.Get("authorization")
		if len(keys) != 1 || keys[0] != base64.StdEncoding.EncodeToString([]byte(token)) {
			return nil, status.Error(codes.Unauthenticated, "standby credential required")
		}
		if info.FullMethod == milvuspb.MilvusService_GetMetrics_FullMethodName {
			return response.Load(), nil
		}
		return handler(ctx, req)
	}))
	milvuspb.RegisterMilvusServiceServer(wire, &milvuspb.UnimplementedMilvusServiceServer{})
	go func() { _ = wire.Serve(lis) }()
	t.Cleanup(wire.Stop)

	local := Params.CommonCfg.ClusterPrefix.GetValue()
	conn := &commonpb.ConnectionParam{Uri: lis.Addr().String()}
	cfg := &commonpb.ReplicateConfiguration{
		Clusters: []*commonpb.MilvusCluster{
			{ClusterId: local, Pchannels: []string{"p"}},
			{ClusterId: "peer", Pchannels: []string{"peer"}, ConnectionParam: conn},
		},
		CrossClusterTopology: []*commonpb.CrossClusterTopology{{SourceClusterId: local, TargetClusterId: "peer"}},
	}
	config := mockey.Mock(ddl.GetReplicationTopology).Return(cfg, nil).Build()
	defer config.UnPatch()
	s := &Server{}
	t.Cleanup(s.closeSplitPeerClients)
	v, err := s.ShardSplitTopology(t.Context())
	require.NoError(t, err)
	task := &datapb.ShardSplitTaskInfo{TaskId: 9, CollectionId: 31, SourceVchannel: "p_31v0"}
	raw, err := json.Marshal(shardSplitPeerProof{Cluster: "peer", Topology: v, Collection: 31, Task: 9, Source: "peer_31v0", PrewarmReady: true, Ready: true})
	require.NoError(t, err)
	response.Store(&milvuspb.GetMetricsResponse{Status: merr.Success(), Response: string(raw)})
	ready, err := s.CheckShardSplitSecondaries(t.Context(), task)
	require.False(t, ready)
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	conn.Token = token
	ready, err = s.CheckShardSplitSecondaries(t.Context(), task)
	require.NoError(t, err)
	require.True(t, ready)

	// Admission reachability probe (task_id=0) succeeds when peer returns Ready=true
	// and rejects when peer returns Ready=false.
	probeRaw, err := json.Marshal(shardSplitPeerProof{Cluster: "peer", Topology: v, Ready: true})
	require.NoError(t, err)
	response.Store(&milvuspb.GetMetricsResponse{Status: merr.Success(), Response: string(probeRaw)})
	require.NoError(t, s.CheckShardSplitPeersReachable(t.Context(), v))

	notReadyRaw, err := json.Marshal(shardSplitPeerProof{Cluster: "peer", Topology: v, Ready: false})
	require.NoError(t, err)
	response.Store(&milvuspb.GetMetricsResponse{Status: merr.Success(), Response: string(notReadyRaw)})
	require.ErrorIs(t, s.CheckShardSplitPeersReachable(t.Context(), v), merr.ErrServiceNotReady)

	response.Store(&milvuspb.GetMetricsResponse{Status: merr.Status(merr.ErrServiceNotReady), Response: string(raw)})
	ready, err = s.CheckShardSplitSecondaries(t.Context(), task)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	require.False(t, ready)
	err = s.CheckShardSplitPeersReachable(t.Context(), v)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	require.ErrorContains(t, err, "standby peer rejected split admission probe")
	require.Equal(t, "peer_unreachable", classifySplitDeferredReason(err))
	response.Store(&milvuspb.GetMetricsResponse{Status: merr.Success(), Response: "{"})
	ready, err = s.CheckShardSplitSecondaries(t.Context(), task)
	var invalid *json.SyntaxError
	require.ErrorAs(t, err, &invalid)
	require.False(t, ready)

	// A REST URL returning the exact proof body as HTTP 200 is not an
	// authenticated Milvus GetMetrics RPC.
	httpPeer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write(raw) }))
	defer httpPeer.Close()
	httpResponse, err := httpPeer.Client().Get(httpPeer.URL)
	require.NoError(t, err)
	body, err := io.ReadAll(httpResponse.Body)
	require.NoError(t, httpResponse.Body.Close())
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, httpResponse.StatusCode)
	require.Equal(t, raw, body)
	conn.Uri = httpPeer.URL
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	ready, err = s.CheckShardSplitSecondaries(ctx, task)
	require.Error(t, err)
	require.False(t, ready)
}

func TestCheckShardSplitPeersReachable(t *testing.T) {
	ctx := t.Context()
	local := Params.CommonCfg.ClusterPrefix.GetValue()
	cfg := &commonpb.ReplicateConfiguration{
		Clusters: []*commonpb.MilvusCluster{
			{ClusterId: "primary", Pchannels: []string{"p"}},
			{ClusterId: local, Pchannels: []string{"q"}},
		},
		CrossClusterTopology: []*commonpb.CrossClusterTopology{
			{SourceClusterId: "primary", TargetClusterId: local},
		},
	}
	topoPatch := mockey.Mock(ddl.GetReplicationTopology).Return(cfg, nil).Build()
	defer topoPatch.UnPatch()

	s, _, _, _ := splitFixture(t)
	v, err := shardSplitTopologyVersion(cfg)
	require.NoError(t, err)

	// Admission probe (task_id == 0) succeeds on a secondary with matching topology.
	rawReq, err := json.Marshal(map[string]any{"topology": v})
	require.NoError(t, err)
	out, err := s.shardSplitPeerReadiness(ctx, nil, gjson.ParseBytes(rawReq))
	require.NoError(t, err)
	var proof shardSplitPeerProof
	require.NoError(t, json.Unmarshal([]byte(out), &proof))
	require.True(t, proof.Ready)
	require.Equal(t, local, proof.Cluster)
	require.Equal(t, v, proof.Topology)

	// Mismatched live topology reports Ready=false.
	badReq, err := json.Marshal(map[string]any{"topology": v + 1})
	require.NoError(t, err)
	out, err = s.shardSplitPeerReadiness(ctx, nil, gjson.ParseBytes(badReq))
	require.NoError(t, err)
	proof = shardSplitPeerProof{}
	require.NoError(t, json.Unmarshal([]byte(out), &proof))
	require.False(t, proof.Ready)

	// Secondary rejects CheckShardSplitPeersReachable; mismatched expectedVersion rejects; version==0 is a no-op.
	require.ErrorIs(t, s.CheckShardSplitPeersReachable(ctx, v), merr.ErrServiceNotReady)
	require.ErrorIs(t, s.CheckShardSplitPeersReachable(ctx, v+1), merr.ErrServiceNotReady)
	topoPatch.UnPatch()
	emptyPatch := mockey.Mock(ddl.GetReplicationTopology).Return(&commonpb.ReplicateConfiguration{}, nil).Build()
	defer emptyPatch.UnPatch()
	require.NoError(t, s.CheckShardSplitPeersReachable(ctx, 0))
	_, err = s.shardSplitPeerReadiness(ctx, nil, gjson.ParseBytes(rawReq))
	require.ErrorIs(t, err, merr.ErrServiceNotReady)

	require.Equal(t, "pchannel_exhausted", classifySplitDeferredReason(merr.Wrapf(merr.ErrServiceResourceInsufficient, "not enough available pchannels")))
	require.Equal(t, "peer_unreachable", classifySplitDeferredReason(merr.WrapErrServiceNotReadyMsg("standby peer is unreachable")))
	require.Equal(t, "ineligible", classifySplitDeferredReason(merr.WrapErrParameterInvalidMsg("collection 1 is ineligible")))
	require.Equal(t, "other", classifySplitDeferredReason(merr.WrapErrServiceNotReadyMsg("already splitting")))
}

func TestStandbySplitReadinessEnforcesSecondaryNodeCapabilities(t *testing.T) {
	ctx := t.Context()
	local := Params.CommonCfg.ClusterPrefix.GetValue()
	cfg := &commonpb.ReplicateConfiguration{
		Clusters: []*commonpb.MilvusCluster{
			{ClusterId: "primary", Pchannels: []string{"p0", "p1"}},
			{ClusterId: local, Pchannels: []string{"p0", "p1"}},
		},
		CrossClusterTopology: []*commonpb.CrossClusterTopology{
			{SourceClusterId: "primary", TargetClusterId: local},
		},
	}
	topoPatch := mockey.Mock(ddl.GetReplicationTopology).Return(cfg, nil).Build()
	defer topoPatch.UnPatch()

	s, task, _, _ := splitFixture(t)
	task.State = datapb.ShardSplitTaskState_ShardSplitPrewarming
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, task))
	v, err := shardSplitTopologyVersion(cfg)
	require.NoError(t, err)

	s.session = &sessionutil.Session{}
	var legacyLive atomic.Bool
	legacyLive.Store(true)
	sessPatch := mockey.Mock((*sessionutil.Session).GetSessions).To(func(_ *sessionutil.Session, _ context.Context, role string) (map[string]*sessionutil.Session, int64, error) {
		sessions := map[string]*sessionutil.Session{
			"1": {SessionRaw: sessionutil.SessionRaw{ServerID: 1, ShardSplitCapable: true}},
			"2": {SessionRaw: sessionutil.SessionRaw{ServerID: 2, Stopping: true, ShardSplitCapable: false}},
		}
		if role == typeutil.QueryNodeRole && legacyLive.Load() {
			sessions["3"] = &sessionutil.Session{SessionRaw: sessionutil.SessionRaw{ServerID: 3, ShardSplitCapable: false}}
		}
		return sessions, 1, nil
	}).Build()
	defer sessPatch.UnPatch()

	admissionReq, err := json.Marshal(map[string]any{"topology": v})
	require.NoError(t, err)
	prewarmReq, err := json.Marshal(map[string]any{
		"collection_id":   task.CollectionId,
		"task_id":         task.TaskId,
		"source_vchannel": task.SourceVchannel,
		"topology":        v,
	})
	require.NoError(t, err)

	// Un-upgraded live node on secondary rejects both admission probe (task_id=0) and prewarm readiness.
	_, err = s.shardSplitPeerReadiness(ctx, nil, gjson.ParseBytes(admissionReq))
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	require.ErrorContains(t, err, "does not advertise shard split capability")

	_, err = s.shardSplitPeerReadiness(ctx, nil, gjson.ParseBytes(prewarmReq))
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	require.ErrorContains(t, err, "does not advertise shard split capability")

	// Once all live nodes advertise ShardSplitCapable (ignoring Stopping sessions), both probes succeed.
	legacyLive.Store(false)
	out, err := s.shardSplitPeerReadiness(ctx, nil, gjson.ParseBytes(admissionReq))
	require.NoError(t, err)
	var proof shardSplitPeerProof
	require.NoError(t, json.Unmarshal([]byte(out), &proof))
	require.True(t, proof.Ready)

	out, err = s.shardSplitPeerReadiness(ctx, nil, gjson.ParseBytes(prewarmReq))
	require.NoError(t, err)
	proof = shardSplitPeerProof{}
	require.NoError(t, json.Unmarshal([]byte(out), &proof))
	require.True(t, proof.Ready)
}

func TestStandbySplitReadinessGuardsCompactionHooksAndImports(t *testing.T) {
	ctx := t.Context()
	local := Params.CommonCfg.ClusterPrefix.GetValue()
	cfg := &commonpb.ReplicateConfiguration{
		Clusters: []*commonpb.MilvusCluster{
			{ClusterId: "primary", Pchannels: []string{"p0", "p1"}},
			{ClusterId: local, Pchannels: []string{"p0", "p1"}},
		},
		CrossClusterTopology: []*commonpb.CrossClusterTopology{
			{SourceClusterId: "primary", TargetClusterId: local},
		},
	}
	topoPatch := mockey.Mock(ddl.GetReplicationTopology).Return(cfg, nil).Build()
	defer topoPatch.UnPatch()

	s, task, _, _ := splitFixture(t)
	task.State = datapb.ShardSplitTaskState_ShardSplitPrewarming
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, task))
	v, err := shardSplitTopologyVersion(cfg)
	require.NoError(t, err)

	admissionReq, err := json.Marshal(map[string]any{"topology": v})
	require.NoError(t, err)
	prewarmReq, err := json.Marshal(map[string]any{
		"collection_id":   task.CollectionId,
		"task_id":         task.TaskId,
		"source_vchannel": task.SourceVchannel,
		"topology":        v,
	})
	require.NoError(t, err)

	// 1. Compaction disabled on secondary rejects admission probe (task_id == 0).
	splitConfig(t, &Params.DataCoordCfg.EnableCompaction, "false")
	_, err = s.shardSplitPeerReadiness(ctx, nil, gjson.ParseBytes(admissionReq))
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	require.ErrorContains(t, err, "compaction disabled")
	splitConfig(t, &Params.DataCoordCfg.EnableCompaction, "true")

	// 2. Missing split runtime hooks on secondary rejects admission probe.
	savedViews := s.splitQueryViews
	s.splitQueryViews = nil
	_, err = s.shardSplitPeerReadiness(ctx, nil, gjson.ParseBytes(admissionReq))
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	require.ErrorContains(t, err, "runtime hooks are not initialized")
	s.splitQueryViews = savedViews

	// 3. Active split import on secondary keeps prewarm readiness Ready=false until cleared.
	require.NoError(t, s.importMeta.AddJob(ctx, bulkimport.NewJob(&datapb.ImportJob{
		JobID:        77,
		CollectionID: task.CollectionId,
		Vchannels:    []string{task.TargetVchannels[0]},
		State:        internalpb.ImportJobState_Uncommitted,
	})))
	out, err := s.shardSplitPeerReadiness(ctx, nil, gjson.ParseBytes(prewarmReq))
	require.NoError(t, err)
	var proof shardSplitPeerProof
	require.NoError(t, json.Unmarshal([]byte(out), &proof))
	require.False(t, proof.Ready)
	require.False(t, proof.PrewarmReady)

	require.NoError(t, s.importMeta.RemoveJob(ctx, 77))
	out, err = s.shardSplitPeerReadiness(ctx, nil, gjson.ParseBytes(prewarmReq))
	require.NoError(t, err)
	proof = shardSplitPeerProof{}
	require.NoError(t, json.Unmarshal([]byte(out), &proof))
	require.True(t, proof.Ready)
	require.True(t, proof.PrewarmReady)
}

func TestSplitPeerClientPoolReuseEvictionAndCausePreservation(t *testing.T) {
	ctx := t.Context()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	var ready atomic.Bool
	var failRPC atomic.Bool
	var authStatusFail atomic.Bool
	srv := grpc.NewServer()
	milvuspb.RegisterMilvusServiceServer(srv, &splitPeerEndpoint{
		statusFn: func() *commonpb.Status {
			if authStatusFail.Load() {
				return merr.Status(merr.ErrPrivilegeNotAuthenticated)
			}
			return nil
		},
		query: func(q gjson.Result) shardSplitPeerProof {
			return shardSplitPeerProof{
				Cluster:      "peer",
				Topology:     q.Get("topology").Uint(),
				Collection:   31,
				Task:         9,
				Source:       "peer_31v0",
				PrewarmReady: ready.Load(),
				Ready:        ready.Load(),
			}
		},
	})
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	local := Params.CommonCfg.ClusterPrefix.GetValue()
	conn := &commonpb.ConnectionParam{Uri: lis.Addr().String(), Token: "tok-1"}
	cfg := &commonpb.ReplicateConfiguration{
		Clusters: []*commonpb.MilvusCluster{
			{ClusterId: local, Pchannels: []string{"p0"}},
			{ClusterId: "peer", Pchannels: []string{"peer"}, ConnectionParam: conn},
		},
		CrossClusterTopology: []*commonpb.CrossClusterTopology{
			{SourceClusterId: local, TargetClusterId: "peer"},
		},
	}
	topoPatch := mockey.Mock(ddl.GetReplicationTopology).Return(cfg, nil).Build()
	defer topoPatch.UnPatch()

	var dialCount atomic.Int32
	var origNewPeer func(context.Context, *commonpb.MilvusCluster) (*milvusclient.Client, error)
	dialPatch := mockey.Mock(cluster.NewPeerClient).Origin(&origNewPeer).To(func(c context.Context, m *commonpb.MilvusCluster) (*milvusclient.Client, error) {
		dialCount.Add(1)
		if failRPC.Load() {
			return nil, merr.ErrPrivilegeNotPermitted
		}
		return origNewPeer(c, m)
	}).Build()
	defer dialPatch.UnPatch()

	s := &Server{}
	t.Cleanup(s.closeSplitPeerClients)
	task := &datapb.ShardSplitTaskInfo{TaskId: 9, CollectionId: 31, SourceVchannel: "p0_31v0"}
	v, err := shardSplitTopologyVersion(cfg)
	require.NoError(t, err)

	// Repeated polls while standby is still prewarming or returns application Status ErrServiceNotReady
	// reuse the single cached client without evicting or redialing.
	ok, err := s.CheckShardSplitSecondaries(ctx, task)
	require.False(t, ok)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	ready.Store(true)
	ok, err = s.CheckShardSplitSecondaries(ctx, task)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, int32(1), dialCount.Load())

	// Rotating token replaces the cached client cleanly.
	conn.Token = "tok-2"
	ok, err = s.CheckShardSplitSecondaries(ctx, task)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, int32(2), dialCount.Load())

	// Application-level auth status (rpcErr == nil, ErrPrivilegeNotAuthenticated) evicts cached client and redials.
	authStatusFail.Store(true)
	ok, err = s.CheckShardSplitSecondaries(ctx, task)
	require.False(t, ok)
	require.ErrorIs(t, err, merr.ErrPrivilegeNotAuthenticated)
	err = s.CheckShardSplitPeersReachable(ctx, v)
	require.ErrorIs(t, err, merr.ErrPrivilegeNotAuthenticated)
	authStatusFail.Store(false)
	ok, err = s.CheckShardSplitSecondaries(ctx, task)
	require.NoError(t, err)
	require.True(t, ok)
	require.GreaterOrEqual(t, dialCount.Load(), int32(4))

	// Rotating token again when dial fails preserves the underlying auth error cause.
	conn.Token = "tok-3"
	failRPC.Store(true)
	err = s.CheckShardSplitPeersReachable(ctx, v)
	require.ErrorIs(t, err, merr.ErrPrivilegeNotPermitted)
	require.Equal(t, "permission_denied", classifySplitDeferredReason(err))
	failRPC.Store(false)

	// Detaching peer from topology prunes its cached client from splitPeerClients.
	cfg.Clusters = cfg.Clusters[:1]
	cfg.CrossClusterTopology = nil
	require.NoError(t, s.CheckShardSplitPeersReachable(ctx, 0))
	s.splitPeerClientsMu.Lock()
	require.Empty(t, s.splitPeerClients)
	s.splitPeerClientsMu.Unlock()

	// Closing cached clients sets splitPeerClientsClosed, rejects subsequent dials,
	// and immediately closes an in-flight dial instead of re-initializing splitPeerClients.
	dialEntered := make(chan struct{})
	releaseDial := make(chan struct{})
	dialPatch.UnPatch()
	inFlightPatch := mockey.Mock(cluster.NewPeerClient).To(func(c context.Context, m *commonpb.MilvusCluster) (*milvusclient.Client, error) {
		cli, err := origNewPeer(c, m)
		close(dialEntered)
		<-releaseDial
		return cli, err
	}).Build()
	defer inFlightPatch.UnPatch()

	inFlightErr := make(chan error, 1)
	member := &commonpb.MilvusCluster{ClusterId: "peer", Pchannels: []string{"peer"}, ConnectionParam: &commonpb.ConnectionParam{Uri: lis.Addr().String(), Token: "tok-4"}}
	go func() {
		_, release, err := s.acquireSplitPeerClient(ctx, member)
		if release != nil {
			release()
		}
		inFlightErr <- err
	}()
	<-dialEntered
	s.closeSplitPeerClients()
	close(releaseDial)
	require.ErrorIs(t, <-inFlightErr, merr.ErrServiceNotReady)
	s.splitPeerClientsMu.Lock()
	require.True(t, s.splitPeerClientsClosed)
	require.Nil(t, s.splitPeerClients)
	s.splitPeerClientsMu.Unlock()
	_, _, err = s.acquireSplitPeerClient(ctx, member)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
}

func TestSplitPeerClientRefcountedLeaseWaitsForInFlightGetMetrics(t *testing.T) {
	ctx := t.Context()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	var gateConnect atomic.Bool
	var connectArrived atomic.Int32
	connectGate := make(chan struct{})

	var blockMetrics atomic.Bool
	metricsEntered := make(chan struct{}, 8)
	releaseMetrics := make(chan struct{})
	srv := grpc.NewServer()
	milvuspb.RegisterMilvusServiceServer(srv, &splitPeerEndpoint{
		connectFn: func() {
			if gateConnect.Load() && connectArrived.Add(1) <= 2 {
				<-connectGate
			}
		},
		rpcErrFn: func() error {
			if blockMetrics.Load() {
				metricsEntered <- struct{}{}
				<-releaseMetrics
			}
			return nil
		},
		query: func(q gjson.Result) shardSplitPeerProof {
			return shardSplitPeerProof{
				Cluster:      "peer",
				Topology:     q.Get("topology").Uint(),
				Collection:   31,
				Task:         9,
				Source:       "peer_31v0",
				PrewarmReady: true,
				Ready:        true,
			}
		},
	})
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	local := Params.CommonCfg.ClusterPrefix.GetValue()
	makeCfg := func(token string) *commonpb.ReplicateConfiguration {
		return &commonpb.ReplicateConfiguration{
			Clusters: []*commonpb.MilvusCluster{
				{ClusterId: local, Pchannels: []string{"p0"}},
				{ClusterId: "peer", Pchannels: []string{"peer"}, ConnectionParam: &commonpb.ConnectionParam{Uri: lis.Addr().String(), Token: token}},
			},
			CrossClusterTopology: []*commonpb.CrossClusterTopology{
				{SourceClusterId: local, TargetClusterId: "peer"},
			},
		}
	}
	var currentCfg atomic.Pointer[commonpb.ReplicateConfiguration]
	currentCfg.Store(makeCfg("tok-1"))
	topoPatch := mockey.Mock(ddl.GetReplicationTopology).To(func(context.Context) (*commonpb.ReplicateConfiguration, error) {
		return currentCfg.Load(), nil
	}).Build()
	defer topoPatch.UnPatch()

	s := &Server{}
	t.Cleanup(s.closeSplitPeerClients)

	// 1. Concurrent initial dial race for the same key deduplicates onto one pooled entry
	// with refs==2, immediately closing the losing duplicate client without racing.
	member1 := currentCfg.Load().Clusters[1]
	gateConnect.Store(true)
	var raceWg sync.WaitGroup
	entries := make([]*splitPeerClientEntry, 2)
	releases := make([]func(), 2)
	for i := range 2 {
		raceWg.Add(1)
		go func(idx int) {
			defer raceWg.Done()
			e, rel, acqErr := s.acquireSplitPeerClient(ctx, member1)
			require.NoError(t, acqErr)
			entries[idx] = e
			releases[idx] = rel
		}(i)
	}
	require.Eventually(t, func() bool { return connectArrived.Load() == 2 }, 3*time.Second, 5*time.Millisecond)
	gateConnect.Store(false)
	close(connectGate)
	raceWg.Wait()
	require.Same(t, entries[0], entries[1])
	s.splitPeerClientsMu.Lock()
	require.Equal(t, 2, entries[0].refs)
	s.splitPeerClientsMu.Unlock()
	// Calling release() multiple times is idempotent via sync.Once.
	releases[0]()
	releases[0]()
	releases[1]()
	s.splitPeerClientsMu.Lock()
	require.Equal(t, 0, entries[0].refs)
	s.splitPeerClientsMu.Unlock()

	// 2. Evicting an entry while an in-flight GetMetrics RPC holds a lease removes the
	// entry from the pool immediately, keeps Close() deferred until release() runs, and
	// closes the underlying client once the in-flight RPC finishes.
	pooledCli := entries[0].cli
	blockMetrics.Store(true)
	task := &datapb.ShardSplitTaskInfo{TaskId: 9, CollectionId: 31, SourceVchannel: "p0_31v0"}

	rpc1Err := make(chan error, 1)
	go func() {
		_, checkErr := s.CheckShardSplitSecondaries(ctx, task)
		rpc1Err <- checkErr
	}()
	<-metricsEntered

	// Evict while CheckShardSplitSecondaries is mid-GetMetrics.
	s.evictSplitPeerClient(entries[0])
	// Second eviction on already-retired entry is a safe no-op.
	s.evictSplitPeerClient(entries[0])
	s.splitPeerClientsMu.Lock()
	require.Empty(t, s.splitPeerClients)
	require.True(t, entries[0].retired)
	require.Equal(t, 1, entries[0].refs)
	s.splitPeerClientsMu.Unlock()
	// Because Close() waits for the in-flight lease, GetService() remains non-nil and race-free!
	require.NotNil(t, pooledCli.GetService(), "Close must wait for in-flight GetMetrics lease to release")

	// Release in-flight GetMetrics -> RPC succeeds and deferred release() closes retired client (setting c.service = nil).
	blockMetrics.Store(false)
	close(releaseMetrics)
	require.NoError(t, <-rpc1Err)
	require.Nil(t, pooledCli.GetService(), "retired client must be closed as soon as last lease releases")

	// 3. Concurrent credential rotation, pruneSplitPeerClients, and closeSplitPeerClients
	// while two in-flight GetMetrics RPCs hold leases on tok-A and tok-B: neither client
	// is closed until its own in-flight GetMetrics completes.
	releaseMetrics = make(chan struct{})
	blockMetrics.Store(true)

	currentCfg.Store(makeCfg("tok-A"))
	memberA := currentCfg.Load().Clusters[1]
	entryA, relA, err := s.acquireSplitPeerClient(ctx, memberA)
	require.NoError(t, err)
	relA()
	cliA := entryA.cli

	rpcAErr := make(chan error, 1)
	go func() {
		_, checkErr := s.CheckShardSplitSecondaries(ctx, task)
		rpcAErr <- checkErr
	}()
	<-metricsEntered

	// Rotate token to tok-B while tok-A RPC is in-flight -> retires entryA without closing cliA!
	currentCfg.Store(makeCfg("tok-B"))
	memberB := currentCfg.Load().Clusters[1]
	entryB, relB, err := s.acquireSplitPeerClient(ctx, memberB)
	require.NoError(t, err)
	cliB := entryB.cli
	require.NotSame(t, cliA, cliB)
	require.NotNil(t, cliA.GetService(), "credential rotation must not close in-flight old client")
	relB()

	rpcBErr := make(chan error, 1)
	go func() {
		_, checkErr := s.CheckShardSplitSecondaries(ctx, task)
		rpcBErr <- checkErr
	}()
	<-metricsEntered

	// Prune and close pool while BOTH cliA and cliB are mid-GetMetrics!
	s.pruneSplitPeerClients(nil, local)
	s.closeSplitPeerClients()
	require.NotNil(t, cliA.GetService())
	require.NotNil(t, cliB.GetService())

	blockMetrics.Store(false)
	close(releaseMetrics)
	require.NoError(t, <-rpcAErr)
	require.NoError(t, <-rpcBErr)
	require.Nil(t, cliA.GetService())
	require.Nil(t, cliB.GetService())
}
