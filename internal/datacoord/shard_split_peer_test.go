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
	"encoding/json"
	"net"
	"sync/atomic"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/tidwall/gjson"
	"google.golang.org/grpc"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/datacoord/ddl"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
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
	task.SourceVchannel = "missing"
	ready, err = s.CheckShardSplitSecondaries(t.Context(), task)
	require.Error(t, err)
	require.False(t, ready)
}

func TestLocalStandbyProofUsesActiveTaskAndWarmState(t *testing.T) {
	s, task, views, _ := splitFixture(t)
	local := Params.CommonCfg.ClusterPrefix.GetValue()
	cfg := &commonpb.ReplicateConfiguration{Clusters: []*commonpb.MilvusCluster{{ClusterId: "other", Pchannels: []string{"q"}}, {ClusterId: local, Pchannels: []string{"p0"}}}, CrossClusterTopology: []*commonpb.CrossClusterTopology{{SourceClusterId: "other", TargetClusterId: local}}}
	var revision uint64 = 21
	get := mockey.Mock(ddl.GetReplicationTopology).To(func(context.Context) (*commonpb.ReplicateConfiguration, uint64, error) { return cfg, revision, nil }).Build()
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
	revision++
	require.False(t, request(task.TaskId).Ready)
	revision--
	views.loaded = true
	require.False(t, request(task.TaskId).Ready)
	cfg = nil
	_, err = s.shardSplitPeerReadiness(t.Context(), nil, gjson.Parse("{}"))
	require.Error(t, err)
}
