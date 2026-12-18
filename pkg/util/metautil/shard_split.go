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
	"fmt"
	"slices"

	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
)

const ShardSplitTaskPrefix = "datacoord-meta/shard-split-task/"

func ShardSplitTaskKey(collectionID, taskID int64) string {
	return fmt.Sprintf("%s%d/%d", ShardSplitTaskPrefix, collectionID, taskID)
}

// IsRetiredSplitSource recognizes a terminal shard, including the interval in which
// its sealed segment and historical schema references are still draining.
func IsRetiredSplitSource(meta *streamingpb.VChannelMeta) bool {
	s := meta.GetSplit()
	return s.GetState() == etcdpb.ShardState_ShardRetired && s.GetSourceVchannel() == meta.GetVchannel() && s.GetSwitchTimeTick() > 0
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

// CanCommitSplitL0 pins a draining L0 bake to the precise switch receipt that authorized it.
func CanCommitSplitL0(active *datapb.ShardSplitTaskInfo, job *datapb.CompactionTask) bool {
	issued := job.GetSplitRouting()
	tick := job.GetPos().GetTimestamp()
	if tick == 0 || active.GetCollectionDropping() || active.GetTaskId() != issued.GetTaskId() {
		return false
	}
	if active.GetState() != datapb.ShardSplitTaskState_ShardSplitDraining {
		return false
	}
	return tick == active.GetSwitchTimeTick() && tick == job.GetSplitSwitchTimeTick()
}
