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

package task

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/hashicorp/golang-lru/v2/expirable"
	"github.com/samber/lo"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/json"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func newCompactionTaskStats(task *datapb.CompactionTask) *metricsinfo.CompactionTask {
	return &metricsinfo.CompactionTask{
		PlanID:       task.PlanID,
		CollectionID: task.CollectionID,
		Type:         task.Type.String(),
		State:        task.State.String(),
		FailReason:   task.FailReason,
		StartTime:    typeutil.TimestampToString(uint64(task.StartTime) * 1000),
		EndTime:      typeutil.TimestampToString(uint64(task.EndTime) * 1000),
		TotalRows:    task.TotalRows,
		InputSegments: lo.Map(task.InputSegments, func(t int64, i int) string {
			return strconv.FormatInt(t, 10)
		}),
		ResultSegments: lo.Map(task.ResultSegments, func(t int64, i int) string {
			return strconv.FormatInt(t, 10)
		}),
		NodeID: task.NodeID,
	}
}

type CompactionTaskMeta struct {
	sync.RWMutex
	ctx                context.Context
	catalog            metastore.GenericCatalog
	tasksByPlanID      map[int64]*datapb.CompactionTask
	planIDsByTriggerID map[int64]map[int64]struct{}
	taskStats          *expirable.LRU[UniqueID, *metricsinfo.CompactionTask]
}

func NewCompactionTaskMeta(ctx context.Context, catalog metastore.GenericCatalog) (*CompactionTaskMeta, error) {
	csm := &CompactionTaskMeta{
		RWMutex:            sync.RWMutex{},
		ctx:                ctx,
		catalog:            catalog,
		tasksByPlanID:      make(map[int64]*datapb.CompactionTask),
		planIDsByTriggerID: make(map[int64]map[int64]struct{}),
		taskStats:          expirable.NewLRU[UniqueID, *metricsinfo.CompactionTask](512, nil, time.Minute*15),
	}
	if err := csm.reloadFromKV(); err != nil {
		return nil, err
	}
	return csm, nil
}

func (csm *CompactionTaskMeta) reloadFromKV() error {
	record := timerecord.NewTimeRecorder("compactionTaskMeta-reloadFromKV")
	compactionTasks, err := metastore.ListValues[*datapb.CompactionTask](csm.ctx, csm.catalog, metastore.CompactionTaskType, nil)
	if err != nil {
		return err
	}
	for _, task := range compactionTasks {
		// Compatibility handling: for milvus ≤v2.4, since compaction task has no PreAllocatedSegmentIDs field,
		// here we just mark the task as failed and wait for the compaction trigger to generate a new one.
		//
		// NOTE:
		// - Only compaction tasks that require pre-allocated segment IDs should be marked
		//   as failed when PreAllocatedSegmentIDs is nil.
		// - Level0DeleteCompaction tasks never use PreAllocatedSegmentIDs and must be ignored here,
		//   otherwise unfinished L0 delete compaction tasks created before upgrade will be
		//   incorrectly marked as failed on reload.
		if !isCompactionTaskFinished(task) &&
			task.PreAllocatedSegmentIDs == nil &&
			!IsL0Compaction(task.GetType()) && task.GetType() != datapb.CompactionType_GlobalStatsCompaction && task.GetType() != datapb.CompactionType_UpdateGlobalStatsCompaction {
			mlog.Warn(csm.ctx, "PreAllocatedSegmentIDs is nil, mark the task as failed",
				mlog.FieldTaskID(task.GetPlanID()),
				mlog.String("type", task.GetType().String()),
				mlog.String("originalState", task.State.String()),
			)
			task.State = datapb.CompactionTaskState_failed
			task.FailReason = fmt.Sprintf("PreAllocatedSegmentIDs is nil, taskID: %v", task.GetPlanID())
		}
		csm.SaveCompactionTaskMemory(task)
	}
	mlog.Info(csm.ctx, "DataCoord compactionTaskMeta reloadFromKV done", mlog.Duration("duration", record.ElapseSpan()))
	return nil
}

// GetCompactionTask returns the plan identity, scope and state needed by owner checks.
// Keep the schema and segment lists out of the periodic per-diff lookup.
func (csm *CompactionTaskMeta) GetCompactionTask(planID int64) *datapb.CompactionTask {
	csm.RLock()
	defer csm.RUnlock()
	task := csm.tasksByPlanID[planID]
	if task == nil {
		return nil
	}
	return &datapb.CompactionTask{
		PlanID: task.GetPlanID(), TriggerID: task.GetTriggerID(), Type: task.GetType(), State: task.GetState(),
		CollectionID: task.GetCollectionID(), Channel: task.GetChannel(), PartitionID: task.GetPartitionID(),
	}
}

// ActiveGlobalStatsTasks returns immutable records, including plans awaiting dispatch.
func (csm *CompactionTaskMeta) ActiveGlobalStatsTasks() map[model.GlobalStatsKey]*datapb.CompactionTask {
	csm.RLock()
	defer csm.RUnlock()
	active := make(map[model.GlobalStatsKey]*datapb.CompactionTask)
	for _, task := range csm.tasksByPlanID {
		if task.GetType() != datapb.CompactionType_GlobalStatsCompaction {
			continue
		}
		switch task.GetState() {
		case datapb.CompactionTaskState_completed, datapb.CompactionTaskState_failed, datapb.CompactionTaskState_timeout, datapb.CompactionTaskState_cleaned:
			continue
		}
		input := task.GetGlobalStatsCompaction()
		active[model.GlobalStatsKey{CollectionID: task.GetCollectionID(), VChannel: task.GetChannel(), FieldID: input.GetFieldId(), GlobalID: input.GetGlobalId()}] = task
	}
	return active
}

// GetCompactionTasks returns task snapshots grouped by trigger.
func (csm *CompactionTaskMeta) GetCompactionTasks() map[int64][]*datapb.CompactionTask {
	csm.RLock()
	defer csm.RUnlock()
	res := make(map[int64][]*datapb.CompactionTask, len(csm.planIDsByTriggerID))
	for _, task := range csm.tasksByPlanID {
		res[task.TriggerID] = append(res[task.TriggerID], proto.Clone(task).(*datapb.CompactionTask))
	}
	return res
}

func (csm *CompactionTaskMeta) GetCompactionTasksByCollection(collectionID int64) map[int64][]*datapb.CompactionTask {
	csm.RLock()
	defer csm.RUnlock()
	res := make(map[int64][]*datapb.CompactionTask)
	for _, task := range csm.tasksByPlanID {
		if task.CollectionID == collectionID {
			res[task.TriggerID] = append(res[task.TriggerID], proto.Clone(task).(*datapb.CompactionTask))
		}
	}
	return res
}

func (csm *CompactionTaskMeta) GetCompactionTasksByTriggerID(triggerID int64) []*datapb.CompactionTask {
	csm.RLock()
	defer csm.RUnlock()
	ids := csm.planIDsByTriggerID[triggerID]
	res := make([]*datapb.CompactionTask, 0, len(ids))
	for id := range ids {
		res = append(res, proto.Clone(csm.tasksByPlanID[id]).(*datapb.CompactionTask))
	}
	return res
}

func (csm *CompactionTaskMeta) SaveCompactionTask(ctx context.Context, task *datapb.CompactionTask) error {
	csm.Lock()
	defer csm.Unlock()
	if err := csm.catalog.Update(ctx, metastore.SaveCompactionTask(task)); err != nil {
		mlog.Error(ctx, "meta update: update compaction task fail", mlog.Err(err))
		return err
	}
	csm.SaveCompactionTaskMemory(task)
	return nil
}

// SaveCompactionTaskMemory is called during initialization or with the write lock held.
func (csm *CompactionTaskMeta) SaveCompactionTaskMemory(task *datapb.CompactionTask) {
	if csm.planIDsByTriggerID[task.TriggerID] == nil {
		csm.planIDsByTriggerID[task.TriggerID] = make(map[int64]struct{})
	}
	csm.tasksByPlanID[task.PlanID] = task
	csm.planIDsByTriggerID[task.TriggerID][task.PlanID] = struct{}{}
	csm.taskStats.Add(task.PlanID, newCompactionTaskStats(task))
}

func (csm *CompactionTaskMeta) DropCompactionTask(ctx context.Context, task *datapb.CompactionTask) error {
	csm.Lock()
	defer csm.Unlock()
	if err := csm.catalog.Update(ctx, metastore.DropCompactionTask(task)); err != nil {
		mlog.Error(ctx, "meta update: drop compaction task fail", mlog.Int64("triggerID", task.TriggerID), mlog.Int64("planID", task.PlanID), mlog.FieldCollectionID(task.CollectionID), mlog.Err(err))
		return err
	}
	delete(csm.tasksByPlanID, task.PlanID)
	delete(csm.planIDsByTriggerID[task.TriggerID], task.PlanID)
	if len(csm.planIDsByTriggerID[task.TriggerID]) == 0 {
		delete(csm.planIDsByTriggerID, task.TriggerID)
	}
	return nil
}

func (csm *CompactionTaskMeta) RemoveTaskStats(planID UniqueID) {
	csm.Lock()
	defer csm.Unlock()
	csm.taskStats.Remove(planID)
}

func (csm *CompactionTaskMeta) TaskStatsJSON() string {
	tasks := csm.taskStats.Values()
	ret, err := json.Marshal(tasks)
	if err != nil {
		return ""
	}
	return string(ret)
}
