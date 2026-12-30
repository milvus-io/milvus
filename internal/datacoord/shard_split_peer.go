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

// shardSplitTopologyVersion fingerprints the live replication cluster topology
// and ordered PChannel mapping for shard split admission and standby checks.
// Connection credentials are excluded while channel order is preserved because
// CDC matches channels by position across sites.
func shardSplitTopologyVersion(cfg *commonpb.ReplicateConfiguration) (uint64, error) {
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
	digest := sha256.Sum256(raw)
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
	cfg, err := ddl.GetReplicationTopology(ctx)
	if err != nil {
		return 0, err
	}
	return shardSplitTopologyVersion(cfg)
}

func (s *Server) shardSplitPeerReadiness(ctx context.Context, _ *milvuspb.GetMetricsRequest, q gjson.Result) (string, error) {
	local := Params.CommonCfg.ClusterPrefix.GetValue()
	config, err := ddl.GetReplicationTopology(ctx)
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
	version, err := shardSplitTopologyVersion(config)
	if err != nil {
		return "", err
	}
	proof := shardSplitPeerProof{
		Cluster:    local,
		Topology:   q.Get("topology").Uint(),
		Collection: q.Get("collection_id").Int(),
		Task:       q.Get("task_id").Int(),
		Source:     q.Get("source_vchannel").String(),
	}
	if proof.Task == 0 {
		// Admission-time reachability probe before PrepareShardSplit creates the task
		// on secondaries: verify secondary role, matching live topology/channel mapping,
		// compaction & runtime hooks readiness, and that every live node advertises
		// shard split capability.
		if helper.GetCurrentCluster().Role() == replicateutil.RoleSecondary && version == proof.Topology {
			if !Params.DataCoordCfg.EnableCompaction.GetAsBool() {
				return "", merr.WrapErrServiceNotReadyMsg("standby %s has compaction disabled for shard split", local)
			}
			if !s.splitRuntimeHooksReady() {
				return "", merr.WrapErrServiceNotReadyMsg("standby %s shard split runtime hooks are not initialized", local)
			}
			if err := s.checkSplitClusterCapabilities(ctx); err != nil {
				return "", err
			}
			proof.Ready = true
		}
		raw, err := json.Marshal(proof)
		return string(raw), err
	}
	task, err := s.meta.ActiveShardSplit(ctx, proof.Collection)
	if err != nil {
		return "", err
	}
	if helper.GetCurrentCluster().Role() == replicateutil.RoleSecondary && version == proof.Topology &&
		task.GetTaskId() == proof.Task && task.GetSourceVchannel() == proof.Source &&
		(task.GetState() == datapb.ShardSplitTaskState_ShardSplitPrewarming || task.GetState() == datapb.ShardSplitTaskState_ShardSplitSwitching) {
		if err := s.checkSplitClusterCapabilities(ctx); err != nil {
			return "", err
		}
		proof.Mixed, proof.PrewarmReady, err = s.LocalShardSplitPrecondition(ctx, task)
		if err != nil {
			return "", err
		}
		proof.Ready = proof.Mixed == 0 && proof.PrewarmReady
	}
	raw, err := json.Marshal(proof)
	return string(raw), err
}

func (s *Server) probeSplitPeers(
	ctx context.Context,
	expectedVersion uint64,
	buildProbe func(helper *replicateutil.ConfigHelper, member *commonpb.MilvusCluster, version uint64) (shardSplitPeerProof, map[string]any, error),
	wrapRPCErr func(cluster string, err error) error,
	mismatchErr func(want shardSplitPeerProof) error,
) error {
	cfg, err := ddl.GetReplicationTopology(ctx)
	if err != nil {
		return err
	}
	version, err := shardSplitTopologyVersion(cfg)
	if err != nil {
		return err
	}
	if expectedVersion != 0 && version != expectedVersion {
		return merr.WrapErrServiceNotReadyMsg("replication topology changed during shard split admission")
	}
	if version == 0 {
		return nil
	}
	local := Params.CommonCfg.ClusterPrefix.GetValue()
	helper, err := replicateutil.NewConfigHelper(local, cfg)
	if err != nil {
		return err
	}
	if helper.GetCurrentCluster().Role() != replicateutil.RolePrimary {
		return merr.WrapErrServiceNotReadyMsg("only a primary can authorize shard split operations")
	}
	probeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	g, gCtx := errgroup.WithContext(probeCtx)
	for _, member := range cfg.GetClusters() {
		if member.GetClusterId() == local {
			continue
		}
		g.Go(func() error {
			want, fields, err := buildProbe(helper, member, version)
			if err != nil {
				return err
			}
			cli, err := cluster.NewPeerClient(gCtx, member)
			if err != nil {
				return merr.Wrapf(err, "standby %s is unreachable for shard split probe", want.Cluster)
			}
			defer func() {
				closeCtx, closeCancel := context.WithTimeout(context.Background(), 2*time.Second)
				_ = cli.Close(closeCtx)
				closeCancel()
			}()
			fields[metricsinfo.MetricTypeKey] = metricsinfo.ShardSplitPrecondition
			fields[metricsinfo.MetricRequestProcessInRoleKey] = typeutil.DataCoordRole
			fields["topology"] = version
			req, err := metricsinfo.ConstructGetMetricsRequest(fields)
			if err != nil {
				return err
			}
			res, rpcErr := cli.GetService().GetMetrics(gCtx, req)
			if err := merr.CheckRPCCall(res, rpcErr); err != nil {
				if wrapRPCErr != nil {
					return wrapRPCErr(want.Cluster, err)
				}
				return err
			}
			var got shardSplitPeerProof
			if err := json.Unmarshal([]byte(res.GetResponse()), &got); err != nil {
				return err
			}
			if got != want {
				return mismatchErr(want)
			}
			return nil
		})
	}
	return g.Wait()
}

// CheckShardSplitSecondaries verifies every currently configured standby cluster
// agrees on the live replication topology/channel mapping and has finished
// prewarming the active split task. Evaluating live topology rather than a
// pinned admission snapshot allows mid-split SwitchOver (promoted primary drives
// cutover once demoted peer prewarms) and AlterReplicateConfig secondary
// detachment to complete without stalling.
func (s *Server) CheckShardSplitSecondaries(ctx context.Context, task *datapb.ShardSplitTaskInfo) (bool, error) {
	p, collection, index, err := funcutil.ParseVChannel(task.GetSourceVchannel())
	if err != nil {
		return false, err
	}
	err = s.probeSplitPeers(ctx, 0,
		func(helper *replicateutil.ConfigHelper, member *commonpb.MilvusCluster, version uint64) (shardSplitPeerProof, map[string]any, error) {
			target, err := helper.GetCurrentCluster().GetTargetChannel(p, member.GetClusterId())
			if err != nil {
				return shardSplitPeerProof{}, nil, err
			}
			source := funcutil.GetVirtualChannel(target, collection, index)
			want := shardSplitPeerProof{
				Cluster:      member.GetClusterId(),
				Topology:     version,
				Collection:   task.GetCollectionId(),
				Task:         task.GetTaskId(),
				Source:       source,
				PrewarmReady: true,
				Ready:        true,
			}
			return want, map[string]any{
				"collection_id":   want.Collection,
				"task_id":         want.Task,
				"source_vchannel": want.Source,
			}, nil
		},
		nil,
		func(want shardSplitPeerProof) error {
			return merr.WrapErrServiceNotReadyMsg("standby %s has not confirmed split %d in the current topology", want.Cluster, want.Task)
		},
	)
	return err == nil, err
}

// CheckShardSplitPeersReachable verifies every configured standby peer is
// reachable in RoleSecondary with a matching live topology before admitting a
// new split task on the primary.
func (s *Server) CheckShardSplitPeersReachable(ctx context.Context, expectedVersion uint64) error {
	return s.probeSplitPeers(ctx, expectedVersion,
		func(_ *replicateutil.ConfigHelper, member *commonpb.MilvusCluster, version uint64) (shardSplitPeerProof, map[string]any, error) {
			return shardSplitPeerProof{Cluster: member.GetClusterId(), Topology: version, Ready: true}, map[string]any{}, nil
		},
		func(cluster string, err error) error {
			return merr.Wrapf(err, "standby %s rejected split admission probe", cluster)
		},
		func(want shardSplitPeerProof) error {
			return merr.WrapErrServiceNotReadyMsg("standby %s is not ready in the current topology for split admission", want.Cluster)
		},
	)
}
