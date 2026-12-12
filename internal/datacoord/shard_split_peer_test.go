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
	"github.com/milvus-io/milvus/internal/datacoord/ddl"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestShardSplitTopologyBindsPeerOrderAndChannelMapping(t *testing.T) {
	cfg := &commonpb.ReplicateConfiguration{Clusters: []*commonpb.MilvusCluster{{ClusterId: "p", Pchannels: []string{"p1", "p2"}}, {ClusterId: "s", Pchannels: []string{"s1", "s2"}}}, CrossClusterTopology: []*commonpb.CrossClusterTopology{{SourceClusterId: "p", TargetClusterId: "s"}}}
	version, err := shardSplitTopologyVersion(cfg, 0)
	require.NoError(t, err)
	require.NotZero(t, version)
	reinstated, err := shardSplitTopologyVersion(cfg, 2)
	require.NoError(t, err)
	require.NotEqual(t, version, reinstated)
	changed := proto.CloneOf(cfg)
	changed.Clusters[0].ConnectionParam = &commonpb.ConnectionParam{Uri: "changed"}
	changed.Clusters[0], changed.Clusters[1] = changed.Clusters[1], changed.Clusters[0]
	got, err := shardSplitTopologyVersion(changed, 0)
	require.NoError(t, err)
	require.Equal(t, version, got)
	changed.Clusters[0].Pchannels = []string{"s2", "s1"}
	got, err = shardSplitTopologyVersion(changed, 0)
	require.NoError(t, err)
	require.NotEqual(t, version, got)
	got, err = shardSplitTopologyVersion(nil, 0)
	require.NoError(t, err)
	require.Zero(t, got)
}

// Serve a real TCP gRPC endpoint so CDC authentication, the SDK handshake,
// metric serialization and exact proof identity are exercised together.
type splitPeerEndpoint struct {
	milvuspb.UnimplementedMilvusServiceServer
	query func(gjson.Result) shardSplitPeerProof
}

func (p *splitPeerEndpoint) GetMetrics(ctx context.Context, req *milvuspb.GetMetricsRequest) (*milvuspb.GetMetricsResponse, error) {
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
		go srv.Serve(lis)
		t.Cleanup(srv.Stop)
		cfg.Clusters = append(cfg.Clusters, &commonpb.MilvusCluster{ClusterId: id, Pchannels: []string{id}, ConnectionParam: &commonpb.ConnectionParam{Uri: lis.Addr().String()}})
		cfg.CrossClusterTopology = append(cfg.CrossClusterTopology, &commonpb.CrossClusterTopology{SourceClusterId: primary, TargetClusterId: id})
	}
	var current *commonpb.ReplicateConfiguration
	get := mockey.Mock(ddl.GetReplicationTopology).To(func(context.Context) (*commonpb.ReplicateConfiguration, uint64, error) { return current, 7, nil }).Build()
	defer get.UnPatch()
	s := &Server{}
	task := &datapb.ShardSplitTaskInfo{TaskId: 9, CollectionId: 31, SourceVchannel: "p0_31v0"}
	ready, err := s.CheckShardSplitSecondaries(t.Context(), task)
	require.NoError(t, err)
	require.True(t, ready)
	current = cfg
	ready, err = s.CheckShardSplitSecondaries(t.Context(), task)
	require.Error(t, err)
	require.False(t, ready)
	task.ReplicateTopologyVersion, err = s.ShardSplitTopology(t.Context())
	require.NoError(t, err)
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

func TestLocalStandbyProofUsesActiveTaskAndWarmState(t *testing.T) {
	s, task, views, _ := splitFixture(t)
	local := Params.CommonCfg.ClusterPrefix.GetValue()
	cfg := &commonpb.ReplicateConfiguration{Clusters: []*commonpb.MilvusCluster{{ClusterId: "other", Pchannels: []string{"q0", "q1"}}, {ClusterId: local, Pchannels: []string{"p0", "p1"}}}, CrossClusterTopology: []*commonpb.CrossClusterTopology{{SourceClusterId: "other", TargetClusterId: local}}}
	var revision uint64 = 21
	var topologyErr error
	get := mockey.Mock(ddl.GetReplicationTopology).To(func(context.Context) (*commonpb.ReplicateConfiguration, uint64, error) {
		return cfg, revision, topologyErr
	}).Build()
	defer get.UnPatch()
	v, err := s.ShardSplitTopology(t.Context())
	require.NoError(t, err)
	task.State = datapb.ShardSplitTaskState_ShardSplitSyncingSecondary
	task.ReplicateTopologyVersion = v
	task.LocalReplicationRevision = revision
	mapping, err := shardSplitTopologyVersion(cfg, 0)
	require.NoError(t, err)
	require.NoError(t, s.meta.SaveShardSplitTask(t.Context(), nil, task))
	request := func(id int64) shardSplitPeerProof {
		query := map[string]any{"collection_id": task.CollectionId, "task_id": id, "source_vchannel": task.SourceVchannel, "topology": v, "channel_mapping": mapping}
		raw, err := json.Marshal(query)
		require.NoError(t, err)
		out, err := s.shardSplitPeerReadiness(t.Context(), nil, gjson.ParseBytes(raw))
		require.NoError(t, err)
		var got shardSplitPeerProof
		require.NoError(t, json.Unmarshal([]byte(out), &got))
		return got
	}
	require.False(t, request(task.TaskId+1).Ready)
	require.True(t, request(task.TaskId).Ready)
	ready, err := s.CheckShardSplitSecondaries(t.Context(), task)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	require.False(t, ready, "a secondary cannot authorize the primary fence")

	// The topology version names the original task. The separate channel map
	// must still identify this site's ordered PChannel mapping.
	originalMapping := mapping
	swapped := proto.CloneOf(cfg)
	swapped.Clusters[0].Pchannels = []string{"q1", "q0"}
	mapping, err = shardSplitTopologyVersion(swapped, 0)
	require.NoError(t, err)
	require.False(t, request(task.TaskId).Ready)
	mapping = originalMapping
	revision++
	require.False(t, request(task.TaskId).Ready)
	revision--
	views.loaded = true
	require.False(t, request(task.TaskId).Ready)
	views.loaded = false
	edge := cfg.CrossClusterTopology[0]
	edge.SourceClusterId, edge.TargetClusterId = edge.TargetClusterId, edge.SourceClusterId
	revision++
	mapping, err = shardSplitTopologyVersion(cfg, 0)
	require.NoError(t, err)
	require.False(t, request(task.TaskId).Ready, "a promoted site cannot issue a standby proof")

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
	go wire.Serve(lis)
	t.Cleanup(wire.Stop)

	local := Params.CommonCfg.ClusterPrefix.GetValue()
	conn := &commonpb.ConnectionParam{Uri: lis.Addr().String()}
	cfg := &commonpb.ReplicateConfiguration{Clusters: []*commonpb.MilvusCluster{{ClusterId: local, Pchannels: []string{"p"}}, {ClusterId: "peer", Pchannels: []string{"peer"}, ConnectionParam: conn}}, CrossClusterTopology: []*commonpb.CrossClusterTopology{{SourceClusterId: local, TargetClusterId: "peer"}}}
	config := mockey.Mock(ddl.GetReplicationTopology).Return(cfg, uint64(13), nil).Build()
	defer config.UnPatch()
	s := &Server{}
	v, err := s.ShardSplitTopology(t.Context())
	require.NoError(t, err)
	task := &datapb.ShardSplitTaskInfo{TaskId: 9, CollectionId: 31, SourceVchannel: "p_31v0", ReplicateTopologyVersion: v}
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

func TestCheckShardSplitPeersReachableAndAbortCooldown(t *testing.T) {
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
	topoPatch := mockey.Mock(ddl.GetReplicationTopology).Return(cfg, uint64(5), nil).Build()
	defer topoPatch.UnPatch()

	s, task, _, _ := splitFixture(t)
	v, err := shardSplitTopologyVersion(cfg, 5)
	require.NoError(t, err)
	mapping, err := shardSplitTopologyVersion(cfg, 0)
	require.NoError(t, err)

	// Admission probe (task_id == 0) succeeds on a secondary with matching channel mapping.
	rawReq, err := json.Marshal(map[string]any{"topology": v, "channel_mapping": mapping})
	require.NoError(t, err)
	out, err := s.shardSplitPeerReadiness(ctx, nil, gjson.ParseBytes(rawReq))
	require.NoError(t, err)
	var proof shardSplitPeerProof
	require.NoError(t, json.Unmarshal([]byte(out), &proof))
	require.True(t, proof.Ready)
	require.Equal(t, local, proof.Cluster)
	require.Equal(t, v, proof.Topology)

	// Mismatched channel mapping reports Ready=false.
	badReq, err := json.Marshal(map[string]any{"topology": v, "channel_mapping": mapping + 1})
	require.NoError(t, err)
	out, err = s.shardSplitPeerReadiness(ctx, nil, gjson.ParseBytes(badReq))
	require.NoError(t, err)
	proof = shardSplitPeerProof{}
	require.NoError(t, json.Unmarshal([]byte(out), &proof))
	require.False(t, proof.Ready)

	// Per-collection abort cooldown activates on ShardSplitAborted and clears on ShardSplitDone.
	origBase, origMax := splitAbortCooldownBase, splitAbortCooldownMax
	splitAbortCooldownBase = time.Minute
	splitAbortCooldownMax = 15 * time.Minute
	t.Cleanup(func() { splitAbortCooldownBase, splitAbortCooldownMax = origBase, origMax })

	require.False(t, s.splitAbortCoolingDown(task.CollectionId))
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, task))
	require.NoError(t, s.saveSplitState(ctx, task, datapb.ShardSplitTaskState_ShardSplitAborted))
	require.True(t, s.splitAbortCoolingDown(task.CollectionId))

	doneTask := proto.CloneOf(task)
	doneTask.TaskId++
	require.NoError(t, s.meta.SaveShardSplitTask(ctx, nil, doneTask))
	require.NoError(t, s.saveSplitState(ctx, doneTask, datapb.ShardSplitTaskState_ShardSplitDone))
	require.False(t, s.splitAbortCoolingDown(task.CollectionId))

	require.Equal(t, "pchannel_exhausted", classifySplitDeferredReason(merr.Wrapf(merr.ErrServiceResourceInsufficient, "not enough available pchannels")))
	require.Equal(t, "peer_unreachable", classifySplitDeferredReason(merr.WrapErrServiceNotReadyMsg("standby peer is unreachable")))
	require.Equal(t, "ineligible", classifySplitDeferredReason(merr.WrapErrParameterInvalidMsg("collection 1 is ineligible")))
	require.Equal(t, "other", classifySplitDeferredReason(merr.WrapErrServiceNotReadyMsg("already splitting")))
}
