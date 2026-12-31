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

package meta

import (
	"slices"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

// Imported segments are already Flushed while their data can still be rolled back.
func segmentOwnerComplete(segment *SegmentInfo) bool {
	return segment == nil || segment.GetState() == commonpb.SegmentState_Dropped ||
		(segment.GetState() == commonpb.SegmentState_Flushed && !segment.GetIsImporting())
}

func (m *Meta) globalStatsOwnerComplete(key model.GlobalStatsKey, partition int64, kind model.GlobalStatsUpdateKind, ownerID int64, getTask func(int64) *datapb.CompactionTask) bool {
	if kind == model.GlobalStatsSegment {
		return segmentOwnerComplete(m.GetSegment(m.Ctx, ownerID))
	}
	task := getTask(ownerID)
	// Task GC does not retract an already published segment/Global update.
	if task == nil {
		return true
	}
	if task.GetCollectionID() != key.CollectionID || task.GetChannel() != key.VChannel || task.GetPartitionID() != partition {
		return false
	}
	// The outcome need not be successful: retain the owner only while it can
	// retry. In particular, timeout is mapped to Retry by the scheduler.
	switch task.GetState() {
	case datapb.CompactionTaskState_completed, datapb.CompactionTaskState_failed, datapb.CompactionTaskState_cleaned:
		return true
	default:
		return false
	}
}

// SelectGlobalStatsCompactionInputs returns a worker snapshot when eligible work meets either trigger.
func (m *Meta) SelectGlobalStatsCompactionInputs(
	info *model.GlobalStatsInfo,
	maxDiffNum int, compactBefore int64,
	getTask func(int64) *datapb.CompactionTask,
) *model.GlobalStatsInfo {
	next := info.CloneForAppend()
	diffCount := 0
	for i := range next.Partitions {
		p := &next.Partitions[i]
		if slices.Contains(next.DroppedPartitions, p.PartitionID) {
			continue
		}
		// Borrow immutable file lists. Expired diffs are cleanup only.
		p.Diffs = nil
		for kind, owners := range info.Partitions[i].Diffs {
			for id, diff := range owners {
				if model.GlobalStatsAfterTruncate(diff.DmlTs, info.TruncateTT) {
					if !m.globalStatsOwnerComplete(info.Key, p.PartitionID, kind, id, getTask) {
						continue
					}
					diffCount++
				}
				p.Diffs.Add(kind, id, diff)
			}
		}
	}
	dueByCount := diffCount > 0 && diffCount >= maxDiffNum
	dueByTime := (diffCount > 0 || len(next.DroppedPartitions) > 0) && next.LastCompactionTime <= compactBefore
	if !dueByCount && !dueByTime {
		return nil
	}
	next.Partitions = slices.DeleteFunc(next.Partitions, func(p model.GlobalStatsPartition) bool {
		return p.Main == 0 && len(p.Diffs) == 0 && !slices.Contains(next.DroppedPartitions, p.PartitionID)
	})
	return next
}
