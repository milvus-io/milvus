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
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"slices"
	"strings"
	"time"

	"github.com/tidwall/gjson"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/cdc/cluster"
	"github.com/milvus-io/milvus/internal/datacoord/ddl"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
	"github.com/milvus-io/milvus/pkg/v3/util/replicateutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Peer versions exclude connection credentials and keep channel order, since
// CDC matches channels by position across sites.
func shardSplitTopologyVersion(cfg *commonpb.ReplicateConfiguration, localRevision uint64) (uint64, error) {
	if len(cfg.GetClusters()) < 2 && len(cfg.GetCrossClusterTopology()) == 0 {
		return 0, nil
	}
	copied := proto.CloneOf(cfg)
	for _, m := range copied.Clusters {
		m.ConnectionParam = nil
	}
	slices.SortFunc(copied.Clusters, func(a, b *commonpb.MilvusCluster) int { return strings.Compare(a.GetClusterId(), b.GetClusterId()) })
	slices.SortFunc(copied.CrossClusterTopology, func(a, b *commonpb.CrossClusterTopology) int {
		if c := strings.Compare(a.GetSourceClusterId(), b.GetSourceClusterId()); c != 0 {
			return c
		}
		return strings.Compare(a.GetTargetClusterId(), b.GetTargetClusterId())
	})
	raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(copied)
	if err != nil {
		return 0, err
	}
	digest := sha256.Sum256(binary.BigEndian.AppendUint64(raw, localRevision))
	return binary.BigEndian.Uint64(digest[:8]), nil
}

type shardSplitPeerProof struct {
	Cluster      string `json:"cluster"`
	Topology     uint64 `json:"topology,string"`
	Collection   int64  `json:"collection_id,string"`
	Task         int64  `json:"task_id,string"`
	Source       string `json:"source_vchannel"`
	Mixed        int64  `json:"remaining_mixed_segments"`
	PrewarmReady bool   `json:"prewarm_ready"`
	Ready        bool   `json:"ready"`
}

func (s *Server) ShardSplitTopology(ctx context.Context) (uint64, error) {
	cfg, revision, err := ddl.GetReplicationTopology(ctx)
	if err != nil {
		return 0, err
	}
	return shardSplitTopologyVersion(cfg, revision)
}

func (s *Server) shardSplitPeerReadiness(ctx context.Context, _ *milvuspb.GetMetricsRequest, q gjson.Result) (string, error) {
	local := Params.CommonCfg.ClusterPrefix.GetValue()
	config, revision, err := ddl.GetReplicationTopology(ctx)
	if err != nil {
		return "", err
	}
	if len(config.GetCrossClusterTopology()) == 0 {
		return "", merr.WrapErrServiceNotReadyMsg("standby split proof requires a configured replication link")
	}
	helper, err := replicateutil.NewConfigHelper(local, config)
	if err != nil {
		return "", err
	}
	mapping, err := shardSplitTopologyVersion(config, 0)
	if err != nil {
		return "", err
	}
	proof := shardSplitPeerProof{Cluster: local, Topology: q.Get("topology").Uint(), Collection: q.Get("collection_id").Int(), Task: q.Get("task_id").Int(), Source: q.Get("source_vchannel").String()}
	task, err := s.meta.ActiveShardSplit(ctx, proof.Collection)
	if err != nil {
		return "", err
	}
	if helper.GetCurrentCluster().Role() == replicateutil.RoleSecondary && mapping == q.Get("channel_mapping").Uint() &&
		task.GetLocalReplicationRevision() == revision && task.GetReplicateTopologyVersion() == proof.Topology &&
		task.GetTaskId() == proof.Task && task.GetSourceVchannel() == proof.Source && task.GetState() == datapb.ShardSplitTaskState_ShardSplitSyncingSecondary {
		proof.Mixed, proof.PrewarmReady, err = s.LocalShardSplitPrecondition(ctx, task)
		if err != nil {
			return "", err
		}
		proof.Ready = proof.Mixed == 0 && proof.PrewarmReady
	}
	raw, err := json.Marshal(proof)
	return string(raw), err
}

func (s *Server) CheckShardSplitSecondaries(ctx context.Context, task *datapb.ShardSplitTaskInfo) (bool, error) {
	cfg, revision, err := ddl.GetReplicationTopology(ctx)
	if err != nil {
		return false, err
	}
	version, err := shardSplitTopologyVersion(cfg, revision)
	if err != nil {
		return false, err
	}
	if version != task.GetReplicateTopologyVersion() {
		return false, merr.WrapErrServiceNotReadyMsg("replication topology changed for split %d", task.GetTaskId())
	}
	if version == 0 {
		return true, nil
	}
	mapping, err := shardSplitTopologyVersion(cfg, 0)
	if err != nil {
		return false, err
	}
	local := Params.CommonCfg.ClusterPrefix.GetValue()
	helper, err := replicateutil.NewConfigHelper(local, cfg)
	if err != nil {
		return false, err
	}
	if helper.GetCurrentCluster().Role() != replicateutil.RolePrimary {
		return false, merr.WrapErrServiceNotReadyMsg("only a primary can authorize the split fence")
	}
	p, collection, index, err := funcutil.ParseVChannel(task.GetSourceVchannel())
	if err != nil {
		return false, err
	}
	probe, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	g, ctx := errgroup.WithContext(probe)
	for _, member := range cfg.GetClusters() {
		if member.GetClusterId() == local {
			continue
		}
		g.Go(func() error {
			target, err := helper.GetCurrentCluster().GetTargetChannel(p, member.GetClusterId())
			if err != nil {
				return err
			}
			want := shardSplitPeerProof{Cluster: member.GetClusterId(), Topology: version, Collection: task.GetCollectionId(), Task: task.GetTaskId(), Source: funcutil.GetVirtualChannel(target, collection, index), PrewarmReady: true, Ready: true}
			client, err := cluster.NewPeerClient(ctx, member)
			if err != nil {
				return err
			}
			defer client.Close(ctx)
			req, err := metricsinfo.ConstructGetMetricsRequest(map[string]any{metricsinfo.MetricTypeKey: metricsinfo.ShardSplitPrecondition, metricsinfo.MetricRequestProcessInRoleKey: typeutil.DataCoordRole, "collection_id": want.Collection, "task_id": want.Task, "topology": version, "channel_mapping": mapping, "source_vchannel": want.Source})
			if err != nil {
				return err
			}
			res, err := client.GetService().GetMetrics(ctx, req)
			if err = merr.CheckRPCCall(res, err); err != nil {
				return err
			}
			var got shardSplitPeerProof
			if err := json.Unmarshal([]byte(res.GetResponse()), &got); err != nil {
				return err
			}
			if got != want {
				return merr.WrapErrServiceNotReadyMsg("standby %s has not confirmed split %d in the current topology", want.Cluster, want.Task)
			}
			return nil
		})
	}
	err = g.Wait()
	return err == nil, err
}
