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

package globalstats

import (
	"context"
	"slices"
	"time"

	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	ctask "github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// Inspector consolidates mains and diffs without reserving segments.
type Inspector struct {
	meta      *meta.Meta
	tasks     *ctask.CompactionTaskMeta
	allocator allocator.Allocator
	scheduler task.GlobalScheduler
	// A failed save may have committed. Retry the same plan and file IDs.
	pending map[model.GlobalStatsKey]*datapb.CompactionTask
}

func NewInspector(mt *meta.Meta, tasks *ctask.CompactionTaskMeta, alloc allocator.Allocator, scheduler task.GlobalScheduler) *Inspector {
	return &Inspector{
		meta: mt, tasks: tasks, allocator: alloc, scheduler: scheduler,
		pending: make(map[model.GlobalStatsKey]*datapb.CompactionTask),
	}
}

func (i *Inspector) Run(ctx context.Context) {
	// Restore outstanding work even when automatic planning has been disabled.
	for _, record := range i.tasks.ActiveGlobalStatsTasks() {
		i.scheduler.Enqueue(ctask.NewGlobalStatsTask(ctx, record, i.meta, i.tasks))
	}

	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			i.inspect(ctx)
		}
	}
}

func (i *Inspector) inspect(ctx context.Context) {
	cfg := &paramtable.Get().DataCoordCfg
	if !cfg.EnableCompaction.GetAsBool() || !cfg.EnableAutoCompaction.GetAsBool() {
		return
	}
	for key, record := range i.pending {
		i.submit(ctx, key, record)
	}

	candidates := i.meta.GlobalStatsCompactionCandidates()
	if len(candidates) == 0 {
		return
	}
	active := i.tasks.ActiveGlobalStatsTasks()
	maxDiffNum := cfg.GlobalStatsCompactionMaxDiffNum.GetAsInt()
	compactBefore := time.Now().Add(-cfg.GlobalStatsCompactionMaxInterval.GetAsDuration(time.Second)).Unix()
	for _, info := range candidates {
		if ctx.Err() != nil {
			return
		}
		if active[info.Key] != nil || i.pending[info.Key] != nil {
			continue
		}
		info = i.meta.SelectGlobalStatsCompactionInputs(info, maxDiffNum, compactBefore, i.tasks.GetCompactionTask)
		// A task can finish between the candidate and active task snapshots.
		if info == nil || !i.meta.IsCurrentGlobalStatsMain(info) {
			continue
		}
		id, end, err := allocator.AllocNWithContext(ctx, i.allocator, int64(len(info.Partitions))+2)
		if err != nil {
			mlog.RatedWarn(ctx, 1, "allocate global stats task IDs failed", mlog.Err(err))
			return
		}
		plan := &datapb.GlobalStatsCompactionPlan{
			CollectionId: info.Key.CollectionID, FieldId: info.Key.FieldID, GlobalId: info.Key.GlobalID,
			InputMain: info.Main, InputDroppedPartitions: slices.Clone(info.DroppedPartitions),
			PreAllocatedFileIds: &datapb.IDRange{Begin: id + 1, End: end},
			TruncateTt:          info.TruncateTT, MainDmlTs: info.MainDmlTs,
		}
		for _, p := range info.Partitions {
			plan.Partitions = append(plan.Partitions, &datapb.GlobalStatsCompactionPartition{
				PartitionId: p.PartitionID, InputMain: p.Main, InputDiffs: p.Diffs.IntoProto(),
			})
		}
		i.submit(ctx, info.Key, &datapb.CompactionTask{
			PlanID: id, TriggerID: id, CollectionID: info.Key.CollectionID, Channel: info.Key.VChannel,
			Type: datapb.CompactionType_GlobalStatsCompaction, State: datapb.CompactionTaskState_pipelining,
			StartTime: time.Now().Unix(), GlobalStatsCompaction: plan,
		})
	}
}

func (i *Inspector) submit(ctx context.Context, key model.GlobalStatsKey, record *datapb.CompactionTask) {
	if err := i.tasks.SaveCompactionTask(ctx, record); err != nil {
		i.pending[key] = record
		return
	}
	delete(i.pending, key)
	i.scheduler.Enqueue(ctask.NewGlobalStatsTask(ctx, record, i.meta, i.tasks))
}
