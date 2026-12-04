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
// in the same transaction as the adopted DataView. An aborted task sorts
// after Done in the protocol and must never authorize an activation.
func HasCommittedSplitAdoption(task *datapb.ShardSplitTaskInfo, collectionID, taskID int64, target string) bool {
	if task.GetCollectionId() != collectionID || task.GetTaskId() != taskID || task.GetFenceTimeTick() == 0 || task.GetTargetDataviewVersion() == nil || !slices.Contains(task.GetTargetVchannels(), target) {
		return false
	}
	switch task.GetState() {
	case datapb.ShardSplitTaskState_ShardSplitActivating, datapb.ShardSplitTaskState_ShardSplitCleaning, datapb.ShardSplitTaskState_ShardSplitRetiringSource, datapb.ShardSplitTaskState_ShardSplitDone:
		return true
	default:
		return false
	}
}
