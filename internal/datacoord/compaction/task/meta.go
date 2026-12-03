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
	ctx     context.Context
	catalog metastore.DataCoordCatalog
	// currently only clustering compaction task is stored in persist meta
	CompactionTasks map[int64]map[int64]*datapb.CompactionTask // triggerID -> planID
	taskStats       *expirable.LRU[UniqueID, *metricsinfo.CompactionTask]

	// Separate from the catalog lock: admission never waits for unrelated KV writes.
	producerMu       sync.Mutex
	producerPlans    map[producerScope]map[int64]struct{} // exclusive TopologyReplace (TrainAndAssign)
	maintenancePlans map[string]map[int64]struct{}        // per-ClusterScope ClusterMaintenanceCompaction
	shufflePlans     map[string]map[int64]struct{}        // concurrent AssignOnly shuffles per ClusterScope
}

type producerScope struct {
	partition int64
	channel   string
}

func clusterTaskScopeKey(t *datapb.CompactionTask) string {
	if s := t.GetClusterScope(); s != nil {
		return fmt.Sprintf("%d/%d/%s/%d", s.GetCollectionId(), s.GetPartitionId(), s.GetChannel(), s.GetFieldId())
	}
	fieldID := int64(0)
	if f := t.GetClusteringKeyField(); f != nil {
		fieldID = f.GetFieldID()
	} else if exp := t.GetExpectedSnapshot(); exp != nil {
		fieldID = exp.GetScope().GetFieldId()
	} else if mp := t.GetMappingSnapshot(); mp != nil {
		fieldID = mp.GetScope().GetFieldId()
	}
	return fmt.Sprintf("%d/%d/%s/%d", t.GetCollectionID(), t.GetPartitionID(), t.GetChannel(), fieldID)
}

func (m *CompactionTaskMeta) HasClusterProducer(partition int64, channel string) bool {
	m.producerMu.Lock()
	defer m.producerMu.Unlock()
	return len(m.producerPlans[producerScope{partition, channel}]) != 0
}

// AdmitClusterProducer owns this physical scope for exclusive TopologyReplace
// (TrainAndAssign) from before input claims until cleanup.
func (m *CompactionTaskMeta) AdmitClusterProducer(t *datapb.CompactionTask, recovered bool) bool {
	m.producerMu.Lock()
	defer m.producerMu.Unlock()
	scope := producerScope{t.GetPartitionID(), t.GetChannel()}
	plans := m.producerPlans[scope]
	if len(plans) != 0 && !recovered {
		return false
	}
	if plans == nil {
		if m.producerPlans == nil {
			m.producerPlans = make(map[producerScope]map[int64]struct{})
		}
		plans = make(map[int64]struct{})
		m.producerPlans[scope] = plans
	}
	plans[t.GetPlanID()] = struct{}{}
	return true
}

func (m *CompactionTaskMeta) ReleaseClusterProducer(t *datapb.CompactionTask) {
	m.producerMu.Lock()
	defer m.producerMu.Unlock()
	scope := producerScope{t.GetPartitionID(), t.GetChannel()}
	plans := m.producerPlans[scope]
	delete(plans, t.GetPlanID())
	if len(plans) == 0 {
		delete(m.producerPlans, scope)
	}
}

func (m *CompactionTaskMeta) HasClusterMaintenance(collectionID, partitionID int64, channel string, fieldID int64) bool {
	m.producerMu.Lock()
	defer m.producerMu.Unlock()
	key := fmt.Sprintf("%d/%d/%s/%d", collectionID, partitionID, channel, fieldID)
	return len(m.maintenancePlans[key]) != 0
}

func (m *CompactionTaskMeta) AdmitClusterMaintenance(t *datapb.CompactionTask, recovered bool) bool {
	m.producerMu.Lock()
	defer m.producerMu.Unlock()
	key := clusterTaskScopeKey(t)
	plans := m.maintenancePlans[key]
	if len(plans) != 0 && !recovered {
		return false
	}
	if plans == nil {
		if m.maintenancePlans == nil {
			m.maintenancePlans = make(map[string]map[int64]struct{})
		}
		plans = make(map[int64]struct{})
		m.maintenancePlans[key] = plans
	}
	plans[t.GetPlanID()] = struct{}{}
	return true
}

func (m *CompactionTaskMeta) ReleaseClusterMaintenance(t *datapb.CompactionTask) {
	m.producerMu.Lock()
	defer m.producerMu.Unlock()
	key := clusterTaskScopeKey(t)
	plans := m.maintenancePlans[key]
	delete(plans, t.GetPlanID())
	if len(plans) == 0 {
		delete(m.maintenancePlans, key)
	}
}

func (m *CompactionTaskMeta) ActiveClusterShuffleCount(collectionID, partitionID int64, channel string, fieldID int64) int {
	m.producerMu.Lock()
	defer m.producerMu.Unlock()
	key := fmt.Sprintf("%d/%d/%s/%d", collectionID, partitionID, channel, fieldID)
	return len(m.shufflePlans[key])
}

func (m *CompactionTaskMeta) TrackClusterShuffle(t *datapb.CompactionTask) {
	m.producerMu.Lock()
	defer m.producerMu.Unlock()
	key := clusterTaskScopeKey(t)
	plans := m.shufflePlans[key]
	if plans == nil {
		if m.shufflePlans == nil {
			m.shufflePlans = make(map[string]map[int64]struct{})
		}
		plans = make(map[int64]struct{})
		m.shufflePlans[key] = plans
	}
	plans[t.GetPlanID()] = struct{}{}
}

func (m *CompactionTaskMeta) ReleaseClusterShuffle(t *datapb.CompactionTask) {
	m.producerMu.Lock()
	defer m.producerMu.Unlock()
	key := clusterTaskScopeKey(t)
	plans := m.shufflePlans[key]
	delete(plans, t.GetPlanID())
	if len(plans) == 0 {
		delete(m.shufflePlans, key)
	}
}

func NewCompactionTaskMeta(ctx context.Context, catalog metastore.DataCoordCatalog) (*CompactionTaskMeta, error) {
	csm := &CompactionTaskMeta{
		RWMutex:         sync.RWMutex{},
		ctx:             ctx,
		catalog:         catalog,
		CompactionTasks: make(map[int64]map[int64]*datapb.CompactionTask, 0),
		taskStats:       expirable.NewLRU[UniqueID, *metricsinfo.CompactionTask](512, nil, time.Minute*15),
	}
	if err := csm.reloadFromKV(); err != nil {
		return nil, err
	}
	return csm, nil
}

func (csm *CompactionTaskMeta) reloadFromKV() error {
	record := timerecord.NewTimeRecorder("compactionTaskMeta-reloadFromKV")
	compactionTasks, err := csm.catalog.ListCompactionTask(csm.ctx)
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
			!IsL0Compaction(task.GetType()) &&
			task.GetType() != datapb.CompactionType_ClusterMaintenanceCompaction {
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

// GetCompactionTasks returns clustering compaction tasks from local cache
func (csm *CompactionTaskMeta) GetCompactionTasks() map[int64][]*datapb.CompactionTask {
	csm.RLock()
	defer csm.RUnlock()
	res := make(map[int64][]*datapb.CompactionTask, 0)
	for triggerID, tasks := range csm.CompactionTasks {
		triggerTasks := make([]*datapb.CompactionTask, 0)
		for _, task := range tasks {
			triggerTasks = append(triggerTasks, proto.Clone(task).(*datapb.CompactionTask))
		}
		res[triggerID] = triggerTasks
	}
	return res
}

func (csm *CompactionTaskMeta) GetCompactionTasksByCollection(collectionID int64) map[int64][]*datapb.CompactionTask {
	csm.RLock()
	defer csm.RUnlock()
	res := make(map[int64][]*datapb.CompactionTask, 0)
	for _, tasks := range csm.CompactionTasks {
		for _, task := range tasks {
			if task.CollectionID == collectionID {
				_, exist := res[task.TriggerID]
				if !exist {
					res[task.TriggerID] = make([]*datapb.CompactionTask, 0)
				}
				res[task.TriggerID] = append(res[task.TriggerID], proto.Clone(task).(*datapb.CompactionTask))
			}
		}
	}
	return res
}

func (csm *CompactionTaskMeta) GetCompactionTasksByTriggerID(triggerID int64) []*datapb.CompactionTask {
	csm.RLock()
	defer csm.RUnlock()
	res := make([]*datapb.CompactionTask, 0)
	tasks, triggerIDExist := csm.CompactionTasks[triggerID]
	if triggerIDExist {
		for _, task := range tasks {
			res = append(res, proto.Clone(task).(*datapb.CompactionTask))
		}
	}
	return res
}

func (csm *CompactionTaskMeta) SaveCompactionTask(ctx context.Context, task *datapb.CompactionTask) error {
	csm.Lock()
	defer csm.Unlock()
	if err := csm.catalog.SaveCompactionTask(ctx, task); err != nil {
		mlog.Error(ctx, "meta update: update compaction task fail", mlog.Err(err))
		return err
	}
	csm.SaveCompactionTaskMemory(task)
	return nil
}

func (csm *CompactionTaskMeta) SaveCompactionTaskMemory(task *datapb.CompactionTask) {
	_, triggerIDExist := csm.CompactionTasks[task.TriggerID]
	if !triggerIDExist {
		csm.CompactionTasks[task.TriggerID] = make(map[int64]*datapb.CompactionTask, 0)
	}
	csm.CompactionTasks[task.TriggerID][task.PlanID] = task
	csm.taskStats.Add(task.PlanID, newCompactionTaskStats(task))
}

func (csm *CompactionTaskMeta) DropCompactionTask(ctx context.Context, task *datapb.CompactionTask) error {
	csm.Lock()
	defer csm.Unlock()
	if err := csm.catalog.DropCompactionTask(ctx, task); err != nil {
		mlog.Error(ctx, "meta update: drop compaction task fail", mlog.Int64("triggerID", task.TriggerID), mlog.Int64("planID", task.PlanID), mlog.FieldCollectionID(task.CollectionID), mlog.Err(err))
		return err
	}
	_, triggerIDExist := csm.CompactionTasks[task.TriggerID]
	if triggerIDExist {
		delete(csm.CompactionTasks[task.TriggerID], task.PlanID)
	}
	if len(csm.CompactionTasks[task.TriggerID]) == 0 {
		delete(csm.CompactionTasks, task.TriggerID)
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
