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
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/hashicorp/golang-lru/v2/expirable"
	"github.com/samber/lo"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/json"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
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
	clusterShuffles map[meta.ClusterScopeKey]map[int64][]int64 // scope -> planID -> sorted targetGroupIDs (empty=L1, non-empty=L2)
}

func NewCompactionTaskMeta(ctx context.Context, catalog metastore.DataCoordCatalog) (*CompactionTaskMeta, error) {
	csm := &CompactionTaskMeta{
		RWMutex:         sync.RWMutex{},
		ctx:             ctx,
		catalog:         catalog,
		CompactionTasks: make(map[int64]map[int64]*datapb.CompactionTask, 0),
		taskStats:       expirable.NewLRU[UniqueID, *metricsinfo.CompactionTask](512, nil, time.Minute*15),
		clusterShuffles: make(map[meta.ClusterScopeKey]map[int64][]int64),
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
			!IsL0Compaction(task.GetType()) {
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

func normalizeTargetGroupIDs(targetGroupIDs []int64) []int64 {
	var clean []int64
	for _, gid := range targetGroupIDs {
		if gid > 0 {
			clean = append(clean, gid)
		}
	}
	if len(clean) == 0 {
		return nil
	}
	slices.Sort(clean)
	return slices.Compact(clean)
}

// AdmitClusterShuffle admits a ClusterShuffleCompaction plan:
//   - L1 Shuffle (no positive targetGroupIDs): no per-scope concurrency cap.
//   - L2 Shuffle (one or more positive targetGroupIDs): strictly single-flight per (scope, gid) across all targetGroupIDs.
func (csm *CompactionTaskMeta) AdmitClusterShuffle(scope *clusteringpb.ClusterScope, planID int64, targetGroupIDs ...int64) bool {
	if csm == nil || scope == nil || planID <= 0 {
		return false
	}
	targets := normalizeTargetGroupIDs(targetGroupIDs)
	key := meta.MakeClusterScopeKey(scope)
	csm.Lock()
	defer csm.Unlock()
	if csm.clusterShuffles == nil {
		csm.clusterShuffles = make(map[meta.ClusterScopeKey]map[int64][]int64)
	}
	byPlan := csm.clusterShuffles[key]
	if byPlan == nil {
		byPlan = make(map[int64][]int64)
		csm.clusterShuffles[key] = byPlan
	}
	if len(targets) > 0 {
		for existingPlan, existingTargets := range byPlan {
			if existingPlan == planID {
				continue
			}
			for _, gid := range targets {
				if slices.Contains(existingTargets, gid) {
					return false
				}
			}
		}
	}
	byPlan[planID] = targets
	return true
}

// TrackClusterShuffle seeds an active ClusterShuffleCompaction plan during restart recovery.
func (csm *CompactionTaskMeta) TrackClusterShuffle(scope *clusteringpb.ClusterScope, planID int64, targetGroupIDs ...int64) {
	if csm == nil || scope == nil || planID <= 0 {
		return
	}
	targets := normalizeTargetGroupIDs(targetGroupIDs)
	key := meta.MakeClusterScopeKey(scope)
	csm.Lock()
	defer csm.Unlock()
	if csm.clusterShuffles == nil {
		csm.clusterShuffles = make(map[meta.ClusterScopeKey]map[int64][]int64)
	}
	byPlan := csm.clusterShuffles[key]
	if byPlan == nil {
		byPlan = make(map[int64][]int64)
		csm.clusterShuffles[key] = byPlan
	}
	byPlan[planID] = targets
}

// ReleaseClusterShuffle removes planID from active ClusterShuffleCompaction tracking.
func (csm *CompactionTaskMeta) ReleaseClusterShuffle(scope *clusteringpb.ClusterScope, planID int64) {
	if csm == nil || planID <= 0 {
		return
	}
	csm.Lock()
	defer csm.Unlock()
	if scope != nil {
		key := meta.MakeClusterScopeKey(scope)
		if byPlan := csm.clusterShuffles[key]; byPlan != nil {
			delete(byPlan, planID)
			if len(byPlan) == 0 {
				delete(csm.clusterShuffles, key)
			}
		}
		return
	}
	for key, byPlan := range csm.clusterShuffles {
		delete(byPlan, planID)
		if len(byPlan) == 0 {
			delete(csm.clusterShuffles, key)
		}
	}
}

func (csm *CompactionTaskMeta) ActiveClusterShuffleCount(scope *clusteringpb.ClusterScope) int {
	if csm == nil || scope == nil {
		return 0
	}
	key := meta.MakeClusterScopeKey(scope)
	csm.RLock()
	defer csm.RUnlock()
	return len(csm.clusterShuffles[key])
}

func (csm *CompactionTaskMeta) ActiveL1ClusterShufflePlanIDs(scope *clusteringpb.ClusterScope) map[int64]struct{} {
	out := make(map[int64]struct{})
	if csm == nil || scope == nil {
		return out
	}
	key := meta.MakeClusterScopeKey(scope)
	csm.RLock()
	defer csm.RUnlock()
	for planID, targets := range csm.clusterShuffles[key] {
		if len(targets) == 0 {
			out[planID] = struct{}{}
		}
	}
	return out
}

func (csm *CompactionTaskMeta) ActiveL2ClusterShuffleGroupPlans(scope *clusteringpb.ClusterScope) map[int64]int64 {
	out := make(map[int64]int64)
	if csm == nil || scope == nil {
		return out
	}
	key := meta.MakeClusterScopeKey(scope)
	csm.RLock()
	defer csm.RUnlock()
	for planID, targets := range csm.clusterShuffles[key] {
		for _, target := range targets {
			if target > 0 {
				out[target] = planID
			}
		}
	}
	return out
}

func (csm *CompactionTaskMeta) HasActiveL2ClusterShuffleForGroup(scope *clusteringpb.ClusterScope, groupID int64) bool {
	if csm == nil || scope == nil || groupID <= 0 {
		return false
	}
	key := meta.MakeClusterScopeKey(scope)
	csm.RLock()
	defer csm.RUnlock()
	for _, targets := range csm.clusterShuffles[key] {
		if slices.Contains(targets, groupID) {
			return true
		}
	}
	return false
}

// ActiveL2ClusterShuffleInputSegments returns input segment IDs of active L2 ClusterShuffleCompaction tasks on scope.
func (csm *CompactionTaskMeta) ActiveL2ClusterShuffleInputSegments(scope *clusteringpb.ClusterScope) map[int64]struct{} {
	out := make(map[int64]struct{})
	if csm == nil || scope == nil {
		return out
	}
	key := meta.MakeClusterScopeKey(scope)
	csm.RLock()
	defer csm.RUnlock()
	byPlan := csm.clusterShuffles[key]
	if len(byPlan) == 0 {
		return out
	}
	l2Plans := make(map[int64]struct{}, len(byPlan))
	for planID, targets := range byPlan {
		if len(targets) > 0 {
			l2Plans[planID] = struct{}{}
		}
	}
	if len(l2Plans) == 0 {
		return out
	}
	for _, triggerTasks := range csm.CompactionTasks {
		for planID, t := range triggerTasks {
			if _, ok := l2Plans[planID]; ok && t != nil {
				for _, segID := range t.GetInputSegments() {
					if segID > 0 {
						out[segID] = struct{}{}
					}
				}
			}
		}
	}
	return out
}
