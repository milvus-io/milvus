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
)

const ShardSplitTaskPrefix = "datacoord-meta/shard-split-task/"

func ShardSplitTaskKey(collectionID, taskID int64) string {
	return fmt.Sprintf("%s%d/%d", ShardSplitTaskPrefix, collectionID, taskID)
}

// HasCommittedSplitAdoption recognizes the task root that DataCoord commits
// in the same transaction as the adopted DataView (requiring Activating..Done,
// a non-zero FenceTimeTick, a non-nil TargetDataviewVersion, and a non-empty
// AdoptManifestChecksum). An aborted task sorts after Done in the protocol and
// must never authorize an activation. Local-domain fence matching and seed
// presence are validated by the WAL activation gate in splitseed.
func HasCommittedSplitAdoption(task *datapb.ShardSplitTaskInfo, collectionID, taskID int64, target string) bool {
	if task.GetCollectionId() != collectionID || task.GetTaskId() != taskID || task.GetFenceTimeTick() == 0 || task.GetTargetDataviewVersion() == nil || task.GetAdoptManifestChecksum() == "" || !slices.Contains(task.GetTargetVchannels(), target) {
		return false
	}
	switch task.GetState() {
	case datapb.ShardSplitTaskState_ShardSplitActivating, datapb.ShardSplitTaskState_ShardSplitCleaning, datapb.ShardSplitTaskState_ShardSplitRetiringSource, datapb.ShardSplitTaskState_ShardSplitDone:
		return true
	default:
		return false
	}
}
