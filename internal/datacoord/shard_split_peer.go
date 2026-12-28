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
	"time"

	"github.com/cockroachdb/errors"
	"github.com/tidwall/gjson"
	"golang.org/x/sync/errgroup"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/client/v3/milvusclient"
	"github.com/milvus-io/milvus/internal/cdc/cluster"
	"github.com/milvus-io/milvus/internal/datacoord/ddl"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
	"github.com/milvus-io/milvus/pkg/v3/util/replicateutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type splitPeerClientKey struct {
	clusterID string
	uri       string
	token     string
}

func newSplitPeerClientKey(member *commonpb.MilvusCluster) splitPeerClientKey {
	conn := member.GetConnectionParam()
	return splitPeerClientKey{
		clusterID: member.GetClusterId(),
		uri:       conn.GetUri(),
		token:     conn.GetToken(),
	}
}

func (s *Server) getSplitPeerClient(ctx context.Context, member *commonpb.MilvusCluster) (*milvusclient.Client, splitPeerClientKey, error) {
	key := newSplitPeerClientKey(member)
	s.splitPeerClientsMu.Lock()
	if s.splitPeerClientsClosed {
		s.splitPeerClientsMu.Unlock()
		return nil, key, merr.WrapErrServiceNotReadyMsg("split peer client pool is closed")
	}
	if cli := s.splitPeerClients[key]; cli != nil {
		s.splitPeerClientsMu.Unlock()
		return cli, key, nil
	}
	s.splitPeerClientsMu.Unlock()

	cli, err := cluster.NewPeerClient(ctx, member)
	if err != nil {
		return nil, key, err
	}

	var stale []*milvusclient.Client
	s.splitPeerClientsMu.Lock()
	if s.splitPeerClientsClosed {
		s.splitPeerClientsMu.Unlock()
		closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = cli.Close(closeCtx)
		cancel()
		return nil, key, merr.WrapErrServiceNotReadyMsg("split peer client pool is closed")
	}
	if s.splitPeerClients == nil {
		s.splitPeerClients = make(map[splitPeerClientKey]*milvusclient.Client)
	}
	if existing := s.splitPeerClients[key]; existing != nil {
		s.splitPeerClientsMu.Unlock()
		closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = cli.Close(closeCtx)
		cancel()
		return existing, key, nil
	}
	for k, old := range s.splitPeerClients {
		if k.clusterID == key.clusterID {
			stale = append(stale, old)
			delete(s.splitPeerClients, k)
		}
	}
	s.splitPeerClients[key] = cli
	s.splitPeerClientsMu.Unlock()

	for _, old := range stale {
		closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = old.Close(closeCtx)
		cancel()
	}
	return cli, key, nil
}

func shouldEvictSplitPeerClient(ctx context.Context, rpcErr, err error) bool {
	if rpcErr != nil && ctx.Err() == nil {
		return true
	}
	return errors.Is(err, merr.ErrPrivilegeNotAuthenticated) || errors.Is(err, merr.ErrPrivilegeNotPermitted)
}

func (s *Server) pruneSplitPeerClients(cfg *commonpb.ReplicateConfiguration, local string) {
	active := make(map[string]struct{}, len(cfg.GetClusters()))
	for _, member := range cfg.GetClusters() {
		if id := member.GetClusterId(); id != "" && id != local {
			active[id] = struct{}{}
		}
	}
	var detached []*milvusclient.Client
	s.splitPeerClientsMu.Lock()
	for k, cli := range s.splitPeerClients {
		if _, ok := active[k.clusterID]; !ok {
			detached = append(detached, cli)
			delete(s.splitPeerClients, k)
		}
	}
	s.splitPeerClientsMu.Unlock()
	for _, cli := range detached {
		closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = cli.Close(closeCtx)
		cancel()
	}
}

func (s *Server) evictSplitPeerClient(key splitPeerClientKey, cli *milvusclient.Client) {
	if cli == nil {
		return
	}
	evicted := false
	s.splitPeerClientsMu.Lock()
	if s.splitPeerClients[key] == cli {
		delete(s.splitPeerClients, key)
		evicted = true
	}
	s.splitPeerClientsMu.Unlock()
	if evicted {
		closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = cli.Close(closeCtx)
		cancel()
	}
}

func (s *Server) closeSplitPeerClients() {
	s.splitPeerClientsMu.Lock()
	s.splitPeerClientsClosed = true
	clients := s.splitPeerClients
	s.splitPeerClients = nil
	s.splitPeerClientsMu.Unlock()
	for _, cli := range clients {
		closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = cli.Close(closeCtx)
		cancel()
	}
}

// Peer versions exclude connection credentials and keep channel order, since
// CDC matches channels by position across sites.
func shardSplitTopologyVersion(cfg *commonpb.ReplicateConfiguration) (uint64, error) {
	return metautil.ShardSplitTopologyVersion(cfg)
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

// CheckShardSplitSecondaries verifies every currently configured standby cluster
// agrees on the live replication topology/channel mapping and has finished
// prewarming the active split task. Evaluating live topology rather than a
// pinned admission snapshot allows mid-split SwitchOver (promoted primary drives
// cutover once demoted peer prewarms) and AlterReplicateConfig secondary
// detachment to complete without stalling.
func (s *Server) CheckShardSplitSecondaries(ctx context.Context, task *datapb.ShardSplitTaskInfo) (bool, error) {
	cfg, err := ddl.GetReplicationTopology(ctx)
	if err != nil {
		return false, err
	}
	version, err := shardSplitTopologyVersion(cfg)
	if err != nil {
		return false, err
	}
	if version == 0 {
		s.pruneSplitPeerClients(nil, "")
		return true, nil
	}
	local := Params.CommonCfg.ClusterPrefix.GetValue()
	s.pruneSplitPeerClients(cfg, local)
	helper, err := replicateutil.NewConfigHelper(local, cfg)
	if err != nil {
		return false, err
	}
	if helper.GetCurrentCluster().Role() != replicateutil.RolePrimary {
		return false, merr.WrapErrServiceNotReadyMsg("only a primary can authorize the split activation")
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
			want := shardSplitPeerProof{
				Cluster:      member.GetClusterId(),
				Topology:     version,
				Collection:   task.GetCollectionId(),
				Task:         task.GetTaskId(),
				Source:       funcutil.GetVirtualChannel(target, collection, index),
				PrewarmReady: true,
				Ready:        true,
			}
			client, key, err := s.getSplitPeerClient(ctx, member)
			if err != nil {
				return err
			}
			req, err := metricsinfo.ConstructGetMetricsRequest(map[string]any{
				metricsinfo.MetricTypeKey:                 metricsinfo.ShardSplitPrecondition,
				metricsinfo.MetricRequestProcessInRoleKey: typeutil.DataCoordRole,
				"collection_id":                           want.Collection,
				"task_id":                                 want.Task,
				"topology":                                version,
				"source_vchannel":                         want.Source,
			})
			if err != nil {
				return err
			}
			res, rpcErr := client.GetService().GetMetrics(ctx, req)
			if err = merr.CheckRPCCall(res, rpcErr); err != nil {
				if shouldEvictSplitPeerClient(ctx, rpcErr, err) {
					s.evictSplitPeerClient(key, client)
				}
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

// CheckShardSplitPeersReachable verifies every configured standby peer is
// reachable in RoleSecondary with a matching live topology before admitting a
// new split task on the primary.
func (s *Server) CheckShardSplitPeersReachable(ctx context.Context, expectedVersion uint64) error {
	cfg, err := ddl.GetReplicationTopology(ctx)
	if err != nil {
		return err
	}
	version, err := shardSplitTopologyVersion(cfg)
	if err != nil {
		return err
	}
	if version != expectedVersion {
		return merr.WrapErrServiceNotReadyMsg("replication topology changed during shard split admission")
	}
	if version == 0 {
		s.pruneSplitPeerClients(nil, "")
		return nil
	}
	local := Params.CommonCfg.ClusterPrefix.GetValue()
	s.pruneSplitPeerClients(cfg, local)
	helper, err := replicateutil.NewConfigHelper(local, cfg)
	if err != nil {
		return err
	}
	if helper.GetCurrentCluster().Role() != replicateutil.RolePrimary {
		return merr.WrapErrServiceNotReadyMsg("only a primary can admit a replicated shard split")
	}
	probe, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	g, ctx := errgroup.WithContext(probe)
	for _, member := range cfg.GetClusters() {
		if member.GetClusterId() == local {
			continue
		}
		g.Go(func() error {
			want := shardSplitPeerProof{Cluster: member.GetClusterId(), Topology: version, Ready: true}
			client, key, err := s.getSplitPeerClient(ctx, member)
			if err != nil {
				return merr.Wrapf(err, "standby %s is unreachable for split admission", want.Cluster)
			}
			req, err := metricsinfo.ConstructGetMetricsRequest(map[string]any{
				metricsinfo.MetricTypeKey:                 metricsinfo.ShardSplitPrecondition,
				metricsinfo.MetricRequestProcessInRoleKey: typeutil.DataCoordRole,
				"topology": version,
			})
			if err != nil {
				return err
			}
			res, rpcErr := client.GetService().GetMetrics(ctx, req)
			if err = merr.CheckRPCCall(res, rpcErr); err != nil {
				if shouldEvictSplitPeerClient(ctx, rpcErr, err) {
					s.evictSplitPeerClient(key, client)
				}
				return merr.Wrapf(err, "standby %s rejected split admission probe", want.Cluster)
			}
			var got shardSplitPeerProof
			if err := json.Unmarshal([]byte(res.GetResponse()), &got); err != nil {
				return err
			}
			if got != want {
				return merr.WrapErrServiceNotReadyMsg("standby %s is not ready in the current topology for split admission", want.Cluster)
			}
			return nil
		})
	}
	return g.Wait()
}
