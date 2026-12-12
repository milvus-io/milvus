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

package metautil

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"slices"
	"strings"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
)

const ShardSplitTaskPrefix = "datacoord-meta/shard-split-task/"

func ShardSplitTaskKey(collectionID, taskID int64) string {
	return fmt.Sprintf("%s%d/%d", ShardSplitTaskPrefix, collectionID, taskID)
}

// HasCommittedSplitAdoption recognizes the task root that DataCoord commits
// in the same transaction as the adopted DataView. An aborted task sorts
// after Done in the protocol and must never authorize an activation.
func HasCommittedSplitAdoption(task *datapb.ShardSplitTaskInfo, collectionID, taskID int64) bool {
	if task.GetCollectionId() != collectionID || task.GetTaskId() != taskID || task.GetFenceTimeTick() == 0 || task.GetTargetDataviewVersion() == nil {
		return false
	}
	switch task.GetState() {
	case datapb.ShardSplitTaskState_ShardSplitActivating, datapb.ShardSplitTaskState_ShardSplitCleaning, datapb.ShardSplitTaskState_ShardSplitRetiringSource, datapb.ShardSplitTaskState_ShardSplitDone:
		return true
	default:
		return false
	}
}

// IsRetiredSplitSource recognizes a terminal shard, including the interval in which
// its sealed segment and historical schema references are still draining.
func IsRetiredSplitSource(meta *streamingpb.VChannelMeta) bool {
	s := meta.GetSplit()
	return s.GetState() == etcdpb.ShardState_ShardRetired && s.GetSourceVchannel() == meta.GetVchannel() && s.GetActivateTimeTick() > 0 && s.GetFenceTimeTick() > 0
}

func IsCompactSplitTombstone(meta *streamingpb.VChannelMeta) bool {
	return IsRetiredSplitSource(meta) && meta.GetSplit().GetSplitTaskId() > 0 && meta.GetCollectionInfo().GetCollectionId() > 0 &&
		meta.GetState() == streamingpb.VChannelState_VCHANNEL_STATE_TOMBSTONED &&
		len(meta.GetCollectionInfo().GetSchemas()) == 0 && len(meta.GetCollectionInfo().GetPartitions()) == 0
}

func HashSplitRoutingFromTask(t *datapb.ShardSplitTaskInfo) *datapb.HashSplitRouting {
	if t == nil {
		return nil
	}
	residues := make(map[string]*datapb.Uint32List, len(t.GetTargetResidues()))
	for k, v := range t.GetTargetResidues() {
		residues[k] = &datapb.Uint32List{Values: slices.Clone(v.GetValues())}
	}
	return &datapb.HashSplitRouting{
		TaskId:          t.GetTaskId(),
		SourceVchannel:  t.GetSourceVchannel(),
		NewShardModulus: t.GetNewShardModulus(),
		TargetVchannels: slices.Clone(t.GetTargetVchannels()),
		TargetResidues:  residues,
	}
}

// CanCommitSplitL0 pins a local bake to the precise receipt that authorized it.
// In particular, a preflush completion cannot update a later round or a fence.
func CanCommitSplitL0(active *datapb.ShardSplitTaskInfo, job *datapb.CompactionTask) bool {
	issued := job.GetShardSplit()
	tick := job.GetPos().GetTimestamp()
	if tick == 0 || active.GetCollectionDropping() || active.GetTaskId() != issued.GetTaskId() {
		return false
	}
	switch active.GetState() {
	case datapb.ShardSplitTaskState_ShardSplitSyncingSecondary:
		return active.GetPreflushCount() == job.GetSplitPreflushCount() && tick == active.GetPreflushTimeTick() && tick == job.GetSplitPreflushTimeTick()
	case datapb.ShardSplitTaskState_ShardSplitFencing:
		return tick == active.GetFenceTimeTick() && tick == job.GetSplitFenceTimeTick()
	}
	return false
}

// ShardSplitTopologyVersion fingerprints the replication cluster topology and
// local configuration revision for shard split admission and FenceSplit fencing.
// Connection credentials are excluded while channel order is preserved because
// CDC matches channels by position across sites.
func ShardSplitTopologyVersion(cfg *commonpb.ReplicateConfiguration, localRevision uint64) (uint64, error) {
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
