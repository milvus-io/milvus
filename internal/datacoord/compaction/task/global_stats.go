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
	"sync/atomic"
	"time"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/datacoord/taskresource"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// GlobalStatsTask uses the compaction catalog and worker protocol, but owns no segments.
type GlobalStatsTask struct {
	*taskcommon.Times
	ctx    context.Context
	meta   *meta.Meta
	tasks  *CompactionTaskMeta
	slot   int64
	record atomic.Pointer[datapb.CompactionTask]
	// Retain the worker's output across publication retries.
	result *datapb.CompactionPlanResult
}

func NewGlobalStatsTask(ctx context.Context, record *datapb.CompactionTask, mt *meta.Meta, tasks *CompactionTaskMeta) *GlobalStatsTask {
	t := &GlobalStatsTask{
		Times: taskcommon.NewTimes(), ctx: ctx, meta: mt, tasks: tasks,
		slot: paramtable.Get().DataCoordCfg.MixCompactionSlotUsage.GetAsInt64(),
	}
	t.record.Store(record)
	if record.GetState() == datapb.CompactionTaskState_executing {
		t.result = mt.PublishedGlobalStatsCompaction(record)
	}
	return t
}

func (t *GlobalStatsTask) GetTaskID() int64             { return t.record.Load().GetPlanID() }
func (t *GlobalStatsTask) GetTaskType() taskcommon.Type { return taskcommon.GlobalStats }
func (t *GlobalStatsTask) GetTaskVersion() int64        { return int64(t.record.Load().GetRetryTimes()) }
func (t *GlobalStatsTask) GetTaskTime(kind taskcommon.TimeType) time.Time {
	return kind.GetTaskTime(t.Times)
}

func (t *GlobalStatsTask) GetTaskState() taskcommon.State {
	record := t.record.Load()
	switch record.GetState() {
	case datapb.CompactionTaskState_meta_saved:
		// The scheduler must keep polling until the terminal record is durable.
		return taskcommon.InProgress
	case datapb.CompactionTaskState_cleaned:
		return taskcommon.FromCompactionState(record.GetTerminalState())
	default:
		return taskcommon.FromCompactionState(record.GetState())
	}
}

func (t *GlobalStatsTask) GetTaskSlot() int64 {
	return t.slot
}

func (t *GlobalStatsTask) GetTaskResource() taskcommon.Resource {
	// Plans contain file IDs without sizes. Use the Mix budget for unknown input.
	return taskresource.MixCompaction(0, 0, 0, nil, false)
}

func (t *GlobalStatsTask) save(opts ...compactionTaskOpt) bool {
	next := proto.Clone(t.record.Load()).(*datapb.CompactionTask)
	for _, opt := range opts {
		opt(next)
	}
	if err := t.tasks.SaveCompactionTask(t.ctx, next); err != nil {
		return false
	}
	t.record.Store(next)
	return true
}

func (t *GlobalStatsTask) finish(state datapb.CompactionTaskState, reason string) {
	// There are no segment reservations to release in a separate cleanup pass.
	t.save(setFailReason(reason), SetState(state), SetState(datapb.CompactionTaskState_cleaned), setEndTime(time.Now().Unix()))
}

func (t *GlobalStatsTask) CreateTaskOnWorker(nodeID int64, cluster session.Cluster, resource taskcommon.Resource) {
	params, err := compaction.GenerateJSONParams(nil)
	if err != nil {
		t.finish(datapb.CompactionTaskState_failed, err.Error())
		return
	}
	// A lost create response is resolved by polling the persisted assignment.
	if !t.save(SetState(datapb.CompactionTaskState_executing), SetNodeID(nodeID)) {
		return
	}
	record := t.record.Load()
	plan := &datapb.CompactionPlan{
		PlanID: record.GetPlanID(), Type: record.GetType(), Channel: record.GetChannel(),
		SlotUsage: t.GetTaskSlot(), JsonParams: params, GlobalStatsCompaction: record.GetGlobalStatsCompaction(),
	}
	if err = cluster.CreateCompaction(nodeID, plan, record.GetCollectionID(), resource); err != nil {
		mlog.Warn(t.ctx, "submit global stats task response uncertain", mlog.FieldTaskID(t.GetTaskID()), mlog.Err(err))
	}
}

func (t *GlobalStatsTask) QueryTaskOnWorker(cluster session.Cluster) {
	record := t.record.Load()
	if record.GetState() == datapb.CompactionTaskState_meta_saved {
		t.finish(datapb.CompactionTaskState_completed, "")
		return
	}
	if t.result == nil {
		t.pollResult(cluster)
		if t.result == nil {
			return
		}
	}
	update, err := model.GlobalStatsCompactionResultFromProto(record.GetPlanID(), record.GetChannel(), record.GetGlobalStatsCompaction(), t.result)
	if err != nil {
		t.finish(datapb.CompactionTaskState_failed, err.Error())
		return
	}
	if _, _, err := t.meta.ApplyGlobalStatsCompaction(t.ctx, update); err != nil {
		// A storage error can follow a committed batch. Keep the instance reserved.
		if errors.Is(err, merr.ErrDataIntegrity) {
			t.finish(datapb.CompactionTaskState_failed, err.Error())
		} else {
			mlog.RatedWarn(t.ctx, 1, "publish global stats task failed", mlog.FieldTaskID(t.GetTaskID()), mlog.Err(err))
		}
		return
	}
	if t.save(SetState(datapb.CompactionTaskState_meta_saved)) {
		t.finish(datapb.CompactionTaskState_completed, "")
	}
}

func (t *GlobalStatsTask) pollResult(cluster session.Cluster) {
	result, err := cluster.QueryCompaction(t.record.Load().GetNodeID(), &datapb.CompactionStateRequest{PlanID: t.GetTaskID()})
	if err != nil {
		if errors.Is(err, merr.ErrCompactionResultNotFound) || errors.Is(err, merr.ErrNodeNotFound) {
			t.finish(datapb.CompactionTaskState_failed, err.Error())
		}
		return
	}
	switch result.GetState() {
	case datapb.CompactionTaskState_failed, datapb.CompactionTaskState_timeout:
		t.finish(datapb.CompactionTaskState_failed, compactionFailReason(result))
	case datapb.CompactionTaskState_completed:
		t.result = result
	}
}

func (t *GlobalStatsTask) DropTaskOnWorker(cluster session.Cluster) {
	if err := cluster.DropCompaction(t.record.Load().GetNodeID(), t.GetTaskID()); err != nil {
		mlog.Warn(t.ctx, "drop global stats task failed", mlog.FieldTaskID(t.GetTaskID()), mlog.Err(err))
	}
}
