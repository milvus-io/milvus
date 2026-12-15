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

package analyze

import (
	"context"
	"maps"
	"strconv"
	"sync"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
)

type AnalyzeMeta struct {
	sync.RWMutex

	Ctx     context.Context
	Catalog metastore.DataCoordCatalog

	// taskID -> analyzeStats
	Tasks map[int64]*indexpb.AnalyzeTask
}

func NewAnalyzeMeta(ctx context.Context, catalog metastore.DataCoordCatalog) (*AnalyzeMeta, error) {
	mt := &AnalyzeMeta{
		Ctx:     ctx,
		Catalog: catalog,
		Tasks:   make(map[int64]*indexpb.AnalyzeTask),
	}

	if err := mt.reloadFromKV(); err != nil {
		return nil, err
	}
	return mt, nil
}

func (m *AnalyzeMeta) reloadFromKV() error {
	record := timerecord.NewTimeRecorder("analyzeMeta-reloadFromKV")

	// load analyze stats
	listed, err := m.Catalog.List(m.Ctx, metastore.AnalyzeTaskType, nil, metastore.ListOptions{})
	if err != nil {
		mlog.Warn(m.Ctx, "analyzeMeta reloadFromKV load analyze tasks failed", mlog.Err(err))
		return err
	}

	// List returns values of the type's Go type only.
	for _, v := range listed.Values {
		task := v.(*indexpb.AnalyzeTask)
		m.Tasks[task.GetTaskID()] = task
	}
	mlog.Info(m.Ctx, "analyzeMeta reloadFromKV done", mlog.Duration("duration", record.ElapseSpan()))
	return nil
}

func (m *AnalyzeMeta) saveTask(newTask *indexpb.AnalyzeTask) error {
	if err := m.Catalog.Update(m.Ctx, metastore.SaveAnalyzeTask(newTask)); err != nil {
		return err
	}
	m.Tasks[newTask.TaskID] = newTask
	return nil
}

func (m *AnalyzeMeta) GetTask(taskID int64) *indexpb.AnalyzeTask {
	m.RLock()
	defer m.RUnlock()

	return m.Tasks[taskID]
}

func (m *AnalyzeMeta) registeredTask(ctx context.Context, id int64) (*indexpb.AnalyzeTask, error) {
	m.Lock()
	defer m.Unlock()
	if t := m.Tasks[id]; t != nil {
		return t, nil
	}
	v, _, err := m.Catalog.Get(ctx, metastore.AnalyzeTaskType, []string{strconv.FormatInt(id, 10)})
	if errors.Is(err, merr.ErrIoKeyNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	t := v.(*indexpb.AnalyzeTask)
	if t.GetTaskID() != id {
		return nil, merr.WrapErrDataIntegrityMsg("Analyze catalog key %d has task %d", id, t.GetTaskID())
	}
	m.Tasks[id] = t
	return t, nil
}

func (m *AnalyzeMeta) AddAnalyzeTask(task *indexpb.AnalyzeTask) error {
	m.Lock()
	defer m.Unlock()

	mlog.Info(m.Ctx, "add analyze task", mlog.FieldTaskID(task.TaskID),
		mlog.FieldCollectionID(task.CollectionID), mlog.FieldPartitionID(task.PartitionID))
	return m.saveTask(task)
}

func (m *AnalyzeMeta) DropTaskFromMemoryLocked(taskID int64) {
	delete(m.Tasks, taskID)
}

func (m *AnalyzeMeta) UpdateVersion(taskID int64, nodeID int64) error {
	m.Lock()
	defer m.Unlock()

	t, ok := m.Tasks[taskID]
	if !ok {
		return merr.WrapErrServiceInternalMsg("there is no task with taskID: %d", taskID)
	}

	cloneT := proto.Clone(t).(*indexpb.AnalyzeTask)
	cloneT.Version++
	cloneT.NodeID = nodeID
	if cloneT.CandidateSnapshot != nil {
		if rotated, ok := metautil.RotateClusterStatsSnapshotAttemptPath(cloneT.CandidateSnapshot); ok {
			cloneT.CandidateSnapshot.Path = rotated
		}
	}
	mlog.Info(m.Ctx, "update task version", mlog.FieldTaskID(taskID), mlog.Int64("newVersion", cloneT.Version),
		mlog.FieldNodeID(nodeID))
	return m.saveTask(cloneT)
}

// WithLiveFinishedTaskForPublish serializes ClusterStatsInit V=1 publication against concurrent
// AbortClusterTask calls under AnalyzeMeta.Lock(), requiring the originating AnalyzeTask to still
// exist in both memory and durable catalog in an unaborted, unreconciled Finished state (and attaching
// an UnchangedSince CAS predicate when the catalog backend supports revisions).
func (m *AnalyzeMeta) WithLiveFinishedTaskForPublish(
	ctx context.Context,
	taskID int64,
	publishFn func(analyzeAction metastore.UpdateAction, applyFn func()) error,
) (live bool, preReadErr error, publishErr error) {
	if m == nil || taskID <= 0 {
		return false, nil, nil
	}
	m.Lock()
	defer m.Unlock()

	t, ok := m.Tasks[taskID]
	if !ok || t == nil || t.GetReconciled() || t.GetState() != indexpb.JobState_JobStateFinished {
		return false, nil, nil
	}

	var rev metastore.Revision
	if m.Catalog != nil {
		if ctx == nil {
			ctx = m.Ctx
		}
		persisted, r, err := m.Catalog.Get(ctx, metastore.AnalyzeTaskType, []string{strconv.FormatInt(taskID, 10)})
		if errors.Is(err, merr.ErrIoKeyNotFound) {
			m.DropTaskFromMemoryLocked(taskID)
			return false, nil, nil
		}
		if err != nil {
			return false, err, nil
		}
		if pt, ok := persisted.(*indexpb.AnalyzeTask); ok && (pt.GetReconciled() || pt.GetState() != indexpb.JobState_JobStateFinished) {
			m.Tasks[taskID] = pt
			return false, nil, nil
		}
		rev = r
	}

	cloneT := proto.Clone(t).(*indexpb.AnalyzeTask)
	cloneT.Reconciled = true
	action := metastore.SaveAnalyzeTask(cloneT)
	if rev > 0 {
		action = action.If(metastore.UnchangedSince(rev))
	}
	applyFn := func() {
		m.Tasks[taskID] = cloneT
	}
	if err := publishFn(action, applyFn); err != nil {
		return true, nil, err
	}
	return true, nil, nil
}

func (m *AnalyzeMeta) MarkReconciled(taskID int64) error {
	m.Lock()
	defer m.Unlock()

	t, ok := m.Tasks[taskID]
	if !ok || t.GetReconciled() {
		return nil
	}
	cloneT := proto.Clone(t).(*indexpb.AnalyzeTask)
	cloneT.Reconciled = true
	return m.saveTask(cloneT)
}

func (m *AnalyzeMeta) BuildingTask(taskID int64) error {
	m.Lock()
	defer m.Unlock()

	t, ok := m.Tasks[taskID]
	if !ok {
		return merr.WrapErrServiceInternalMsg("there is no task with taskID: %d", taskID)
	}

	cloneT := proto.Clone(t).(*indexpb.AnalyzeTask)
	cloneT.State = indexpb.JobState_JobStateInProgress
	mlog.Info(m.Ctx, "task will be building", mlog.FieldTaskID(taskID))

	return m.saveTask(cloneT)
}

func (m *AnalyzeMeta) UpdateState(taskID int64, state indexpb.JobState, failReason string) error {
	m.Lock()
	defer m.Unlock()

	t, ok := m.Tasks[taskID]
	if !ok {
		return merr.WrapErrServiceInternalMsg("there is no task with taskID: %d", taskID)
	}

	cloneT := proto.Clone(t).(*indexpb.AnalyzeTask)
	cloneT.State = state
	cloneT.FailReason = failReason
	mlog.Info(m.Ctx, "update analyze task state", mlog.FieldTaskID(taskID), mlog.String("state", state.String()),
		mlog.String("failReason", failReason))

	return m.saveTask(cloneT)
}

func (m *AnalyzeMeta) FinishTask(taskID int64, result *workerpb.AnalyzeResult) error {
	if result == nil {
		return merr.WrapErrServiceInternalMsg("nil analyze result for taskID: %d", taskID)
	}
	m.Lock()
	defer m.Unlock()

	t, ok := m.Tasks[taskID]
	if !ok {
		return merr.WrapErrServiceInternalMsg("there is no task with taskID: %d", taskID)
	}
	if result.GetVersion() != 0 && t.GetVersion() != 0 && result.GetVersion() != t.GetVersion() {
		return merr.WrapErrDataIntegrityMsg("stale Analyze result for task %d", taskID)
	}
	if t.GetState() == indexpb.JobState_JobStateFinished || t.GetState() == indexpb.JobState_JobStateFailed {
		if t.GetState() == result.GetState() &&
			t.GetCentroidsFile() == result.GetCentroidsFile() &&
			t.GetFailReason() == result.GetFailReason() {
			return nil
		}
		return merr.WrapErrDataIntegrityMsg("conflicting terminal Analyze result for task %d", taskID)
	}

	mlog.Info(m.Ctx, "finish task meta...", mlog.FieldTaskID(taskID), mlog.String("state", result.GetState().String()),
		mlog.String("failReason", result.GetFailReason()))

	cloneT := proto.Clone(t).(*indexpb.AnalyzeTask)
	cloneT.State = result.GetState()
	cloneT.FailReason = result.GetFailReason()
	cloneT.CentroidsFile = result.GetCentroidsFile()
	if result.GetPublishedSnapshot() != nil {
		cloneT.PublishedSnapshot = proto.Clone(result.GetPublishedSnapshot()).(*clusteringpb.ClusterSnapshotRef)
	}
	return m.saveTask(cloneT)
}

func (m *AnalyzeMeta) GetAllTasks() map[int64]*indexpb.AnalyzeTask {
	m.RLock()
	defer m.RUnlock()

	return maps.Clone(m.Tasks)
}

func (m *AnalyzeMeta) CheckCleanAnalyzeTask(taskID UniqueID) (bool, *indexpb.AnalyzeTask) {
	m.RLock()
	defer m.RUnlock()

	if t, ok := m.Tasks[taskID]; ok {
		if t.State == indexpb.JobState_JobStateFinished {
			return true, t
		}
		return false, t
	}
	return true, nil
}
