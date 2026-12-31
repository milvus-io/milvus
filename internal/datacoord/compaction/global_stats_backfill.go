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

package compaction

import (
	"context"
	"time"

	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

// Explicit rebuilds use the same segment reservation and recovery path as sort.
func (m *CompactionTriggerManager) triggerGlobalStatsBackfill(ctx context.Context) {
	// A full queue still allows completion checks without collecting more segments.
	limit := Params.DataCoordCfg.CompactionTaskQueueCapacity.GetAsInt()
	if m.inspector.isFull() {
		limit = 0
	} else if maxTasks := Params.DataCoordCfg.CompactionMaxTaskNum.GetAsInt(); maxTasks > 0 {
		limit = min(limit, maxTasks)
	}
	for _, segment := range m.meta.GlobalStatsBackfillCandidates(ctx, limit) {
		if ctx.Err() != nil || m.inspector.isFull() {
			return
		}
		c := m.meta.GetCollection(segment.GetCollectionID())
		if !c.IsCreated() {
			continue
		}
		id, err := m.allocator.AllocID(ctx)
		if err != nil {
			mlog.Warn(ctx, "allocate BM25 backfill plan", mlog.Err(err))
			return
		}
		now := time.Now().Unix()
		task := &datapb.CompactionTask{
			PlanID: id, TriggerID: id, CollectionID: c.ID, Channel: segment.GetInsertChannel(), PartitionID: segment.GetPartitionID(),
			Type: datapb.CompactionType_UpdateGlobalStatsCompaction, State: datapb.CompactionTaskState_pipelining,
			StartTime: now, LastStateStartTime: now, Schema: c.Schema, InputSegments: []int64{segment.GetID()},
			TotalRows: segment.GetNumOfRows(), MaxSize: max(1, segment.GetSegmentSize()),
		}
		if err := enqueueCompaction(ctx, m.inspector, task); err != nil {
			mlog.Warn(ctx, "enqueue BM25 backfill", mlog.FieldSegmentID(segment.GetID()), mlog.Err(err))
		}
	}
}
