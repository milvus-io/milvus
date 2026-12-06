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

package index

import "C"

import (
	"context"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type IndexTaskInfo struct {
	EncryptionState           indexpb.IndexEncryptionState
	Cancel                    context.CancelFunc
	State                     commonpb.IndexState
	FileKeys                  []string
	SerializedSize            uint64
	MemSize                   uint64
	FailReason                string
	CurrentIndexVersion       int32
	CurrentScalarIndexVersion int32
	IndexStorePathVersion     indexpb.IndexStorePathVersion
	ExecStartMs               int64
	ExecEndMs                 int64
	CostTimeMs                int64
	CostCPUNum                int64

	// task statistics
	statistic *indexpb.JobInfo
}

func (i *IndexTaskInfo) Clone() *IndexTaskInfo {
	return &IndexTaskInfo{
		Cancel:                    i.Cancel,
		State:                     i.State,
		FileKeys:                  common.CloneStringList(i.FileKeys),
		SerializedSize:            i.SerializedSize,
		MemSize:                   i.MemSize,
		FailReason:                i.FailReason,
		CurrentIndexVersion:       i.CurrentIndexVersion,
		CurrentScalarIndexVersion: i.CurrentScalarIndexVersion,
		IndexStorePathVersion:     i.IndexStorePathVersion,
		EncryptionState:           i.EncryptionState,
		ExecStartMs:               i.ExecStartMs,
		ExecEndMs:                 i.ExecEndMs,
		CostTimeMs:                i.CostTimeMs,
		CostCPUNum:                i.CostCPUNum,
		statistic:                 typeutil.Clone(i.statistic),
	}
}

func (i *IndexTaskInfo) ToIndexTaskInfo(buildID int64) *workerpb.IndexTaskInfo {
	return &workerpb.IndexTaskInfo{
		BuildID:                   buildID,
		State:                     i.State,
		IndexFileKeys:             i.FileKeys,
		SerializedSize:            i.SerializedSize,
		MemSize:                   i.MemSize,
		FailReason:                i.FailReason,
		CurrentIndexVersion:       i.CurrentIndexVersion,
		CurrentScalarIndexVersion: i.CurrentScalarIndexVersion,
		IndexStorePathVersion:     i.IndexStorePathVersion,
		EncryptionState:           i.EncryptionState,
	}
}

type TaskManager struct {
	ctx                  context.Context
	stateLock            sync.Mutex
	indexTasks           map[Key]*IndexTaskInfo
	analyzeTasks         map[Key]*AnalyzeTaskInfo
	clusterRefreshTasks  map[Key]*VectorClusterRefreshTaskInfo
	clusterScoreTasks    map[Key]*VectorClusterScoreTaskInfo
	statsTasks           map[Key]*StatsTaskInfo
}

func NewTaskManager(ctx context.Context) *TaskManager {
	return &TaskManager{
		ctx:                 ctx,
		indexTasks:          make(map[Key]*IndexTaskInfo),
		analyzeTasks:        make(map[Key]*AnalyzeTaskInfo),
		clusterRefreshTasks: make(map[Key]*VectorClusterRefreshTaskInfo),
		clusterScoreTasks:   make(map[Key]*VectorClusterScoreTaskInfo),
		statsTasks:          make(map[Key]*StatsTaskInfo),
	}
}

func (m *TaskManager) LoadOrStoreIndexTask(ClusterID string, buildID typeutil.UniqueID, info *IndexTaskInfo) *IndexTaskInfo {
	m.stateLock.Lock()
	defer m.stateLock.Unlock()
	key := Key{ClusterID: ClusterID, TaskID: buildID}
	oldInfo, ok := m.indexTasks[key]
	if ok {
		return oldInfo
	}
	m.indexTasks[key] = info
	return nil
}

func (m *TaskManager) LoadIndexTaskState(ClusterID string, buildID typeutil.UniqueID) commonpb.IndexState {
	key := Key{ClusterID: ClusterID, TaskID: buildID}
	m.stateLock.Lock()
	defer m.stateLock.Unlock()
	task, ok := m.indexTasks[key]
	if !ok {
		return commonpb.IndexState_IndexStateNone
	}
	return task.State
}

func (m *TaskManager) StoreIndexTaskState(ClusterID string, buildID typeutil.UniqueID, expected *IndexTaskInfo, state commonpb.IndexState, failReason string) {
	key := Key{ClusterID: ClusterID, TaskID: buildID}
	m.stateLock.Lock()
	defer m.stateLock.Unlock()
	if task, ok := m.indexTasks[key]; ok && task == expected {
		mlog.Debug(m.ctx, "store task state", mlog.String("clusterID", ClusterID), mlog.FieldBuildID(buildID),
			mlog.String("state", state.String()), mlog.String("fail reason", failReason))
		task.State = state
		task.FailReason = failReason
	}
}

func (m *TaskManager) StoreIndexTaskExecutionStart(clusterID string, buildID typeutil.UniqueID, expected *IndexTaskInfo, startMs int64, costCPUNum int64) {
	key := Key{ClusterID: clusterID, TaskID: buildID}
	m.stateLock.Lock()
	defer m.stateLock.Unlock()
	if task, ok := m.indexTasks[key]; ok && task == expected {
		task.ExecStartMs = startMs
		task.CostCPUNum = costCPUNum
		task.ExecEndMs = 0
		task.CostTimeMs = 0
	}
}

// StoreIndexTaskExecutionEndWithState records the execution-end cost bookkeeping
// together with the final task state/failReason in a single critical section, so
// a concurrent reader can never observe a final cost paired with a stale state
// (or vice versa).
func (m *TaskManager) StoreIndexTaskExecutionEndWithState(clusterID string, buildID typeutil.UniqueID, expected *IndexTaskInfo, endMs int64, costTimeMs int64, state commonpb.IndexState, failReason string) {
	key := Key{ClusterID: clusterID, TaskID: buildID}
	m.stateLock.Lock()
	defer m.stateLock.Unlock()
	if task, ok := m.indexTasks[key]; ok && task == expected {
		mlog.Debug(m.ctx, "store task execution end with state", mlog.String("clusterID", clusterID), mlog.FieldBuildID(buildID),
			mlog.String("state", state.String()), mlog.String("fail reason", failReason),
			mlog.Int64("costTimeMs", costTimeMs))
		task.ExecEndMs = endMs
		task.CostTimeMs = costTimeMs
		task.State = state
		task.FailReason = failReason
	}
}

func (m *TaskManager) ForeachIndexTaskInfo(fn func(ClusterID string, buildID typeutil.UniqueID, info *IndexTaskInfo)) {
	m.stateLock.Lock()
	defer m.stateLock.Unlock()
	for key, info := range m.indexTasks {
		fn(key.ClusterID, key.TaskID, info)
	}
}

func (m *TaskManager) GetIndexTaskInfo(clusterID string, buildID typeutil.UniqueID) *IndexTaskInfo {
	m.stateLock.Lock()
	defer m.stateLock.Unlock()

	if info, ok := m.indexTasks[Key{ClusterID: clusterID, TaskID: buildID}]; ok {
		return info.Clone()
	}
	return nil
}

func (m *TaskManager) StoreIndexFilesAndStatistic(
	ClusterID string,
	buildID typeutil.UniqueID,
	expected *IndexTaskInfo,
	fileKeys []string,
	serializedSize uint64,
	memSize uint64,
	currentIndexVersion int32,
	currentScalarIndexVersion int32,
	indexStorePathVersion indexpb.IndexStorePathVersion,
	encryptionState indexpb.IndexEncryptionState,
) {
	key := Key{ClusterID: ClusterID, TaskID: buildID}
	m.stateLock.Lock()
	defer m.stateLock.Unlock()
	if info, ok := m.indexTasks[key]; ok && info == expected {
		info.FileKeys = common.CloneStringList(fileKeys)
		info.SerializedSize = serializedSize
		info.EncryptionState = encryptionState
		info.MemSize = memSize
		info.CurrentIndexVersion = currentIndexVersion
		info.CurrentScalarIndexVersion = currentScalarIndexVersion
		info.IndexStorePathVersion = indexStorePathVersion
		return
	}
}

// RemoveIndexTask rolls back registration only if this attempt still owns it.
func (m *TaskManager) RemoveIndexTask(key Key, expected *IndexTaskInfo) {
	m.stateLock.Lock()
	defer m.stateLock.Unlock()
	if m.indexTasks[key] == expected {
		delete(m.indexTasks, key)
	}
}

func (m *TaskManager) DeleteIndexTaskInfos(ctx context.Context, keys []Key) []*IndexTaskInfo {
	m.stateLock.Lock()
	defer m.stateLock.Unlock()
	deleted := make([]*IndexTaskInfo, 0, len(keys))
	for _, key := range keys {
		info, ok := m.indexTasks[key]
		if ok {
			deleted = append(deleted, info)
			delete(m.indexTasks, key)
			mlog.Info(ctx, "delete task infos",
				mlog.String("cluster_id", key.ClusterID), mlog.FieldBuildID(key.TaskID))
		}
	}
	return deleted
}

func (m *TaskManager) deleteAllIndexTasks() []*IndexTaskInfo {
	m.stateLock.Lock()
	deletedTasks := m.indexTasks
	m.indexTasks = make(map[Key]*IndexTaskInfo)
	m.stateLock.Unlock()

	deleted := make([]*IndexTaskInfo, 0, len(deletedTasks))
	for _, info := range deletedTasks {
		deleted = append(deleted, info)
	}
	return deleted
}

type AnalyzeTaskInfo struct {
	Cancel        context.CancelFunc
	State         indexpb.JobState
	FailReason    string
	CentroidsFile string
	Version       int64
}

type VectorClusterRefreshTaskInfo struct {
	Cancel            context.CancelFunc
	State             indexpb.JobState
	FailReason        string
	Version           int64
	PublishedSnapshot *clusteringpb.ClusterSnapshotRef
	CentroidsUpdated  bool
	DriftedGroupIDs   []int64
}

type VectorClusterScoreTaskInfo struct {
	Cancel      context.CancelFunc
	State       indexpb.JobState
	FailReason  string
	Version     int64
	GroupScores map[int64]float64
}

func (m *TaskManager) LoadOrStoreAnalyzeTask(clusterID string, taskID typeutil.UniqueID, info *AnalyzeTaskInfo) *AnalyzeTaskInfo {
	m.stateLock.Lock()
	defer m.stateLock.Unlock()
	key := Key{ClusterID: clusterID, TaskID: taskID}
	oldInfo, ok := m.analyzeTasks[key]
	if ok {
		return oldInfo
	}
	m.analyzeTasks[key] = info
	return nil
}

func (m *TaskManager) LoadAnalyzeTaskState(clusterID string, taskID typeutil.UniqueID) indexpb.JobState {
	key := Key{ClusterID: clusterID, TaskID: taskID}
	m.stateLock.Lock()
	defer m.stateLock.Unlock()
	task, ok := m.analyzeTasks[key]
	if !ok {
		return indexpb.JobState_JobStateNone
	}
	return task.State
}

func (m *TaskManager) StoreAnalyzeTaskState(clusterID string, taskID typeutil.UniqueID, expected *AnalyzeTaskInfo, state indexpb.JobState, failReason string) {
	key := Key{ClusterID: clusterID, TaskID: taskID}
	m.stateLock.Lock()
	defer m.stateLock.Unlock()
	if task, ok := m.analyzeTasks[key]; ok && task == expected {
		mlog.Info(m.ctx, "store analyze task state", mlog.String("clusterID", clusterID), mlog.Int64("TaskID", taskID),
			mlog.String("state", state.String()), mlog.String("fail reason", failReason))
		task.State = state
		task.FailReason = failReason
	}
}

func (m *TaskManager) StoreAnalyzeFilesAndStatistic(clusterID string, taskID int64, expected *AnalyzeTaskInfo, centroidsFile string) {
	m.stateLock.Lock()
	defer m.stateLock.Unlock()
	if info := m.analyzeTasks[Key{ClusterID: clusterID, TaskID: taskID}]; info != nil && info == expected {
		info.CentroidsFile = centroidsFile
	}
}

func (m *TaskManager) GetAnalyzeTaskInfo(clusterID string, taskID typeutil.UniqueID) *AnalyzeTaskInfo {
	m.stateLock.Lock()
	defer m.stateLock.Unlock()

	if info, ok := m.analyzeTasks[Key{ClusterID: clusterID, TaskID: taskID}]; ok {
		return &AnalyzeTaskInfo{
			Cancel:        info.Cancel,
			State:         info.State,
			FailReason:    info.FailReason,
			Version:       info.Version,
			CentroidsFile: info.CentroidsFile,
		}
	}
	return nil
}

func (m *TaskManager) LoadOrStoreVectorClusterRefreshTask(clusterID string, taskID typeutil.UniqueID, info *VectorClusterRefreshTaskInfo) *VectorClusterRefreshTaskInfo {
	m.stateLock.Lock()
	defer m.stateLock.Unlock()
	key := Key{ClusterID: clusterID, TaskID: taskID}
	if oldInfo, ok := m.clusterRefreshTasks[key]; ok {
		return oldInfo
	}
	m.clusterRefreshTasks[key] = info
	return nil
}

func (m *TaskManager) LoadVectorClusterRefreshTaskState(clusterID string, taskID typeutil.UniqueID) indexpb.JobState {
	m.stateLock.Lock()
	defer m.stateLock.Unlock()
	if task, ok := m.clusterRefreshTasks[Key{ClusterID: clusterID, TaskID: taskID}]; ok {
		return task.State
	}
	return indexpb.JobState_JobStateNone
}

func (m *TaskManager) StoreVectorClusterRefreshTaskState(clusterID string, taskID typeutil.UniqueID, expected *VectorClusterRefreshTaskInfo, state indexpb.JobState, failReason string) {
	m.stateLock.Lock()
	defer m.stateLock.Unlock()
	if task, ok := m.clusterRefreshTasks[Key{ClusterID: clusterID, TaskID: taskID}]; ok && task == expected {
		mlog.Info(m.ctx, "store vector cluster refresh task state", mlog.String("clusterID", clusterID), mlog.Int64("TaskID", taskID),
			mlog.String("state", state.String()), mlog.String("fail reason", failReason))
		task.State = state
		task.FailReason = failReason
	}
}

func (m *TaskManager) StoreVectorClusterRefreshResult(clusterID string, taskID int64, expected *VectorClusterRefreshTaskInfo, published *clusteringpb.ClusterSnapshotRef, centroidsUpdated bool, driftedGroupIDs []int64) {
	m.stateLock.Lock()
	defer m.stateLock.Unlock()
	if info := m.clusterRefreshTasks[Key{ClusterID: clusterID, TaskID: taskID}]; info != nil && info == expected {
		if published != nil {
			info.PublishedSnapshot = proto.Clone(published).(*clusteringpb.ClusterSnapshotRef)
		}
		info.CentroidsUpdated = centroidsUpdated
		info.DriftedGroupIDs = append([]int64(nil), driftedGroupIDs...)
	}
}

func (m *TaskManager) GetVectorClusterRefreshTaskInfo(clusterID string, taskID typeutil.UniqueID) *VectorClusterRefreshTaskInfo {
	m.stateLock.Lock()
	defer m.stateLock.Unlock()
	if info, ok := m.clusterRefreshTasks[Key{ClusterID: clusterID, TaskID: taskID}]; ok {
		var pub *clusteringpb.ClusterSnapshotRef
		if info.PublishedSnapshot != nil {
			pub = proto.Clone(info.PublishedSnapshot).(*clusteringpb.ClusterSnapshotRef)
		}
		return &VectorClusterRefreshTaskInfo{
			Cancel:            info.Cancel,
			State:             info.State,
			FailReason:        info.FailReason,
			Version:           info.Version,
			PublishedSnapshot: pub,
			CentroidsUpdated:  info.CentroidsUpdated,
			DriftedGroupIDs:   append([]int64(nil), info.DriftedGroupIDs...),
		}
	}
	return nil
}

func (m *TaskManager) RemoveVectorClusterRefreshTask(key Key, expected *VectorClusterRefreshTaskInfo) {
	m.stateLock.Lock()
	defer m.stateLock.Unlock()
	if m.clusterRefreshTasks[key] == expected {
		delete(m.clusterRefreshTasks, key)
	}
}

func (m *TaskManager) DeleteVectorClusterRefreshTaskInfos(ctx context.Context, keys []Key) []*VectorClusterRefreshTaskInfo {
	m.stateLock.Lock()
	defer m.stateLock.Unlock()
	deleted := make([]*VectorClusterRefreshTaskInfo, 0, len(keys))
	for _, key := range keys {
		if info, ok := m.clusterRefreshTasks[key]; ok {
			deleted = append(deleted, info)
			delete(m.clusterRefreshTasks, key)
			mlog.Info(ctx, "delete vector cluster refresh task info",
				mlog.String("clusterID", key.ClusterID), mlog.Int64("TaskID", key.TaskID))
		}
	}
	return deleted
}

func (m *TaskManager) deleteAllVectorClusterRefreshTasks() []*VectorClusterRefreshTaskInfo {
	m.stateLock.Lock()
	deletedTasks := m.clusterRefreshTasks
	m.clusterRefreshTasks = make(map[Key]*VectorClusterRefreshTaskInfo)
	m.stateLock.Unlock()
	deleted := make([]*VectorClusterRefreshTaskInfo, 0, len(deletedTasks))
	for _, info := range deletedTasks {
		deleted = append(deleted, info)
	}
	return deleted
}

func (m *TaskManager) LoadOrStoreVectorClusterScoreTask(clusterID string, taskID typeutil.UniqueID, info *VectorClusterScoreTaskInfo) *VectorClusterScoreTaskInfo {
	m.stateLock.Lock()
	defer m.stateLock.Unlock()
	key := Key{ClusterID: clusterID, TaskID: taskID}
	if oldInfo, ok := m.clusterScoreTasks[key]; ok {
		return oldInfo
	}
	m.clusterScoreTasks[key] = info
	return nil
}

func (m *TaskManager) LoadVectorClusterScoreTaskState(clusterID string, taskID typeutil.UniqueID) indexpb.JobState {
	m.stateLock.Lock()
	defer m.stateLock.Unlock()
	if task, ok := m.clusterScoreTasks[Key{ClusterID: clusterID, TaskID: taskID}]; ok {
		return task.State
	}
	return indexpb.JobState_JobStateNone
}

func (m *TaskManager) StoreVectorClusterScoreTaskState(clusterID string, taskID typeutil.UniqueID, expected *VectorClusterScoreTaskInfo, state indexpb.JobState, failReason string) {
	m.stateLock.Lock()
	defer m.stateLock.Unlock()
	if task, ok := m.clusterScoreTasks[Key{ClusterID: clusterID, TaskID: taskID}]; ok && task == expected {
		mlog.Info(m.ctx, "store vector cluster score task state", mlog.String("clusterID", clusterID), mlog.Int64("TaskID", taskID),
			mlog.String("state", state.String()), mlog.String("fail reason", failReason))
		task.State = state
		task.FailReason = failReason
	}
}

func (m *TaskManager) StoreVectorClusterScoreResult(clusterID string, taskID int64, expected *VectorClusterScoreTaskInfo, groupScores map[int64]float64) {
	m.stateLock.Lock()
	defer m.stateLock.Unlock()
	if info := m.clusterScoreTasks[Key{ClusterID: clusterID, TaskID: taskID}]; info != nil && info == expected {
		if groupScores != nil {
			info.GroupScores = make(map[int64]float64, len(groupScores))
			for k, v := range groupScores {
				info.GroupScores[k] = v
			}
		}
	}
}

func (m *TaskManager) GetVectorClusterScoreTaskInfo(clusterID string, taskID typeutil.UniqueID) *VectorClusterScoreTaskInfo {
	m.stateLock.Lock()
	defer m.stateLock.Unlock()
	if info, ok := m.clusterScoreTasks[Key{ClusterID: clusterID, TaskID: taskID}]; ok {
		var scores map[int64]float64
		if info.GroupScores != nil {
			scores = make(map[int64]float64, len(info.GroupScores))
			for k, v := range info.GroupScores {
				scores[k] = v
			}
		}
		return &VectorClusterScoreTaskInfo{
			Cancel:      info.Cancel,
			State:       info.State,
			FailReason:  info.FailReason,
			Version:     info.Version,
			GroupScores: scores,
		}
	}
	return nil
}

func (m *TaskManager) RemoveVectorClusterScoreTask(key Key, expected *VectorClusterScoreTaskInfo) {
	m.stateLock.Lock()
	defer m.stateLock.Unlock()
	if m.clusterScoreTasks[key] == expected {
		delete(m.clusterScoreTasks, key)
	}
}

func (m *TaskManager) DeleteVectorClusterScoreTaskInfos(ctx context.Context, keys []Key) []*VectorClusterScoreTaskInfo {
	m.stateLock.Lock()
	defer m.stateLock.Unlock()
	deleted := make([]*VectorClusterScoreTaskInfo, 0, len(keys))
	for _, key := range keys {
		if info, ok := m.clusterScoreTasks[key]; ok {
			deleted = append(deleted, info)
			delete(m.clusterScoreTasks, key)
			mlog.Info(ctx, "delete vector cluster score task info",
				mlog.String("clusterID", key.ClusterID), mlog.Int64("TaskID", key.TaskID))
		}
	}
	return deleted
}

func (m *TaskManager) deleteAllVectorClusterScoreTasks() []*VectorClusterScoreTaskInfo {
	m.stateLock.Lock()
	deletedTasks := m.clusterScoreTasks
	m.clusterScoreTasks = make(map[Key]*VectorClusterScoreTaskInfo)
	m.stateLock.Unlock()
	deleted := make([]*VectorClusterScoreTaskInfo, 0, len(deletedTasks))
	for _, info := range deletedTasks {
		deleted = append(deleted, info)
	}
	return deleted
}

// RemoveAnalyzeTask rolls back registration only if this attempt still owns it.
func (m *TaskManager) RemoveAnalyzeTask(key Key, expected *AnalyzeTaskInfo) {
	m.stateLock.Lock()
	defer m.stateLock.Unlock()
	if m.analyzeTasks[key] == expected {
		delete(m.analyzeTasks, key)
	}
}

func (m *TaskManager) DeleteAnalyzeTaskInfos(ctx context.Context, keys []Key) []*AnalyzeTaskInfo {
	m.stateLock.Lock()
	defer m.stateLock.Unlock()
	deleted := make([]*AnalyzeTaskInfo, 0, len(keys))
	for _, key := range keys {
		info, ok := m.analyzeTasks[key]
		if ok {
			deleted = append(deleted, info)
			delete(m.analyzeTasks, key)
			mlog.Info(ctx, "delete analyze task infos",
				mlog.String("clusterID", key.ClusterID), mlog.Int64("TaskID", key.TaskID))
		}
	}
	return deleted
}

func (m *TaskManager) deleteAllAnalyzeTasks() []*AnalyzeTaskInfo {
	m.stateLock.Lock()
	deletedTasks := m.analyzeTasks
	m.analyzeTasks = make(map[Key]*AnalyzeTaskInfo)
	m.stateLock.Unlock()

	deleted := make([]*AnalyzeTaskInfo, 0, len(deletedTasks))
	for _, info := range deletedTasks {
		deleted = append(deleted, info)
	}
	return deleted
}

func (m *TaskManager) HasInProgressTask() bool {
	m.stateLock.Lock()
	defer m.stateLock.Unlock()
	for _, info := range m.indexTasks {
		if info.State == commonpb.IndexState_InProgress {
			return true
		}
	}

	for _, info := range m.analyzeTasks {
		if info.State == indexpb.JobState_JobStateInProgress {
			return true
		}
	}
	for _, info := range m.clusterRefreshTasks {
		if info.State == indexpb.JobState_JobStateInProgress {
			return true
		}
	}
	for _, info := range m.clusterScoreTasks {
		if info.State == indexpb.JobState_JobStateInProgress {
			return true
		}
	}
	return false
}

func (m *TaskManager) WaitTaskFinish() {
	if !m.HasInProgressTask() {
		return
	}

	gracefulTimeout := &paramtable.Get().DataNodeCfg.GracefulStopTimeout
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	timeoutCtx, cancel := context.WithTimeout(m.ctx, gracefulTimeout.GetAsDuration(time.Second))
	defer cancel()
	for {
		select {
		case <-ticker.C:
			if !m.HasInProgressTask() {
				return
			}
		case <-timeoutCtx.Done():
			mlog.Warn(m.ctx, "timeout, the index node has some progress task")
			for _, info := range m.indexTasks {
				if info.State == commonpb.IndexState_InProgress {
					mlog.Warn(m.ctx, "progress task", mlog.Any("info", info))
				}
			}
			for _, info := range m.analyzeTasks {
				if info.State == indexpb.JobState_JobStateInProgress {
					mlog.Warn(m.ctx, "progress task", mlog.Any("info", info))
				}
			}
			return
		}
	}
}

type StatsTaskInfo struct {
	Cancel           context.CancelFunc
	State            indexpb.JobState
	FailReason       string
	CollID           typeutil.UniqueID
	PartID           typeutil.UniqueID
	SegID            typeutil.UniqueID
	InsertChannel    string
	NumRows          int64
	InsertLogs       []*datapb.FieldBinlog
	StatsLogs        []*datapb.FieldBinlog
	TextStatsLogs    map[int64]*datapb.TextIndexStats
	Bm25Logs         []*datapb.FieldBinlog
	JSONKeyStatsLogs map[int64]*datapb.JsonKeyStats
	FileResources    []*internalpb.FileResourceInfo
	BaseManifest     string
	Manifest         string
}

func (s *StatsTaskInfo) Clone() *StatsTaskInfo {
	return &StatsTaskInfo{
		Cancel:           s.Cancel,
		State:            s.State,
		FailReason:       s.FailReason,
		CollID:           s.CollID,
		PartID:           s.PartID,
		SegID:            s.SegID,
		InsertChannel:    s.InsertChannel,
		NumRows:          s.NumRows,
		InsertLogs:       s.CloneInsertLogs(),
		StatsLogs:        s.CloneStatsLogs(),
		TextStatsLogs:    s.CloneTextStatsLogs(),
		Bm25Logs:         s.CloneBm25Logs(),
		JSONKeyStatsLogs: s.CloneJSONKeyStatsLogs(),
		FileResources:    s.CloneFileResources(),
		BaseManifest:     s.BaseManifest,
		Manifest:         s.Manifest,
	}
}

func (s *StatsTaskInfo) ToStatsResult(taskID int64) *workerpb.StatsResult {
	return &workerpb.StatsResult{
		TaskID:           taskID,
		State:            s.State,
		FailReason:       s.FailReason,
		CollectionID:     s.CollID,
		PartitionID:      s.PartID,
		SegmentID:        s.SegID,
		Channel:          s.InsertChannel,
		InsertLogs:       s.InsertLogs,
		StatsLogs:        s.StatsLogs,
		TextStatsLogs:    s.TextStatsLogs,
		Bm25Logs:         s.Bm25Logs,
		NumRows:          s.NumRows,
		JsonKeyStatsLogs: s.JSONKeyStatsLogs,
		BaseManifest:     s.BaseManifest,
		Manifest:         s.Manifest,
	}
}

func (s *StatsTaskInfo) CloneFileResources() []*internalpb.FileResourceInfo {
	clone := make([]*internalpb.FileResourceInfo, len(s.FileResources))
	for i, resource := range s.FileResources {
		clone[i] = typeutil.Clone(resource)
	}
	return clone
}

func (s *StatsTaskInfo) CloneInsertLogs() []*datapb.FieldBinlog {
	clone := make([]*datapb.FieldBinlog, len(s.InsertLogs))
	for i, log := range s.InsertLogs {
		clone[i] = typeutil.Clone(log)
	}
	return clone
}

func (s *StatsTaskInfo) CloneStatsLogs() []*datapb.FieldBinlog {
	clone := make([]*datapb.FieldBinlog, len(s.StatsLogs))
	for i, log := range s.StatsLogs {
		clone[i] = typeutil.Clone(log)
	}
	return clone
}

func (s *StatsTaskInfo) CloneTextStatsLogs() map[int64]*datapb.TextIndexStats {
	clone := make(map[int64]*datapb.TextIndexStats)
	for k, v := range s.TextStatsLogs {
		clone[k] = typeutil.Clone(v)
	}
	return clone
}

func (s *StatsTaskInfo) CloneBm25Logs() []*datapb.FieldBinlog {
	clone := make([]*datapb.FieldBinlog, len(s.Bm25Logs))
	for i, log := range s.Bm25Logs {
		clone[i] = typeutil.Clone(log)
	}
	return clone
}

func (s *StatsTaskInfo) CloneJSONKeyStatsLogs() map[int64]*datapb.JsonKeyStats {
	clone := make(map[int64]*datapb.JsonKeyStats)
	for k, v := range s.JSONKeyStatsLogs {
		clone[k] = typeutil.Clone(v)
	}
	return clone
}

func (m *TaskManager) LoadOrStoreStatsTask(clusterID string, taskID typeutil.UniqueID, info *StatsTaskInfo) *StatsTaskInfo {
	m.stateLock.Lock()
	defer m.stateLock.Unlock()
	key := Key{ClusterID: clusterID, TaskID: taskID}
	oldInfo, ok := m.statsTasks[key]
	if ok {
		return oldInfo
	}
	m.statsTasks[key] = info
	return nil
}

func (m *TaskManager) GetStatsTaskState(clusterID string, taskID typeutil.UniqueID) indexpb.JobState {
	key := Key{ClusterID: clusterID, TaskID: taskID}
	m.stateLock.Lock()
	defer m.stateLock.Unlock()
	task, ok := m.statsTasks[key]
	if !ok {
		return indexpb.JobState_JobStateNone
	}
	return task.State
}

func (m *TaskManager) StoreStatsTaskState(clusterID string, taskID typeutil.UniqueID, expected *StatsTaskInfo, state indexpb.JobState, failReason string) {
	key := Key{ClusterID: clusterID, TaskID: taskID}
	m.stateLock.Lock()
	defer m.stateLock.Unlock()
	if task, ok := m.statsTasks[key]; ok && task == expected {
		mlog.Info(m.ctx, "store stats task state", mlog.String("clusterID", clusterID), mlog.Int64("TaskID", taskID),
			mlog.String("state", state.String()), mlog.String("fail reason", failReason))
		task.State = state
		task.FailReason = failReason
	}
}

func (m *TaskManager) StorePKSortStatsResult(
	ClusterID string,
	taskID typeutil.UniqueID,
	expected *StatsTaskInfo,
	collID typeutil.UniqueID,
	partID typeutil.UniqueID,
	segID typeutil.UniqueID,
	channel string,
	numRows int64,
	insertLogs []*datapb.FieldBinlog,
	statsLogs []*datapb.FieldBinlog,
	bm25Logs []*datapb.FieldBinlog,
	manifest string,
) {
	key := Key{ClusterID: ClusterID, TaskID: taskID}
	m.stateLock.Lock()
	defer m.stateLock.Unlock()
	if info, ok := m.statsTasks[key]; ok && info == expected {
		info.CollID = collID
		info.PartID = partID
		info.SegID = segID
		info.InsertChannel = channel
		info.NumRows = numRows
		info.InsertLogs = insertLogs
		info.StatsLogs = statsLogs
		info.Bm25Logs = bm25Logs
		info.Manifest = manifest
		return
	}
}

func (m *TaskManager) StoreStatsTextIndexResult(
	ClusterID string,
	taskID typeutil.UniqueID,
	expected *StatsTaskInfo,
	collID typeutil.UniqueID,
	partID typeutil.UniqueID,
	segID typeutil.UniqueID,
	channel string,
	texIndexLogs map[int64]*datapb.TextIndexStats,
	baseManifest string,
	manifest string,
) {
	key := Key{ClusterID: ClusterID, TaskID: taskID}
	m.stateLock.Lock()
	defer m.stateLock.Unlock()
	if info, ok := m.statsTasks[key]; ok && info == expected {
		info.TextStatsLogs = texIndexLogs
		info.SegID = segID
		info.CollID = collID
		info.PartID = partID
		info.InsertChannel = channel
		info.BaseManifest = baseManifest
		info.Manifest = manifest
	}
}

func (m *TaskManager) StoreJSONKeyStatsResult(
	clusterID string,
	taskID typeutil.UniqueID,
	expected *StatsTaskInfo,
	collID typeutil.UniqueID,
	partID typeutil.UniqueID,
	segID typeutil.UniqueID,
	channel string,
	jsonKeyIndexLogs map[int64]*datapb.JsonKeyStats,
	baseManifest string,
	manifest string,
) {
	key := Key{ClusterID: clusterID, TaskID: taskID}
	m.stateLock.Lock()
	defer m.stateLock.Unlock()
	if info, ok := m.statsTasks[key]; ok && info == expected {
		info.JSONKeyStatsLogs = jsonKeyIndexLogs
		info.SegID = segID
		info.CollID = collID
		info.PartID = partID
		info.InsertChannel = channel
		info.BaseManifest = baseManifest
		info.Manifest = manifest
	}
}

func (m *TaskManager) GetStatsTaskInfo(clusterID string, taskID typeutil.UniqueID) *StatsTaskInfo {
	m.stateLock.Lock()
	defer m.stateLock.Unlock()

	if info, ok := m.statsTasks[Key{ClusterID: clusterID, TaskID: taskID}]; ok {
		return info.Clone()
	}
	return nil
}

// RemoveStatsTask rolls back registration only if this attempt still owns it.
func (m *TaskManager) RemoveStatsTask(key Key, expected *StatsTaskInfo) {
	m.stateLock.Lock()
	defer m.stateLock.Unlock()
	if m.statsTasks[key] == expected {
		delete(m.statsTasks, key)
	}
}

func (m *TaskManager) DeleteStatsTaskInfos(ctx context.Context, keys []Key) []*StatsTaskInfo {
	m.stateLock.Lock()
	defer m.stateLock.Unlock()
	deleted := make([]*StatsTaskInfo, 0, len(keys))
	for _, key := range keys {
		info, ok := m.statsTasks[key]
		if ok {
			deleted = append(deleted, info)
			delete(m.statsTasks, key)
			mlog.Info(ctx, "delete stats task infos",
				mlog.String("clusterID", key.ClusterID), mlog.Int64("TaskID", key.TaskID))
		}
	}
	return deleted
}

func (m *TaskManager) deleteAllStatsTasks() []*StatsTaskInfo {
	m.stateLock.Lock()
	deletedTasks := m.statsTasks
	m.statsTasks = make(map[Key]*StatsTaskInfo)
	m.stateLock.Unlock()

	deleted := make([]*StatsTaskInfo, 0, len(deletedTasks))
	for _, info := range deletedTasks {
		deleted = append(deleted, info)
	}
	return deleted
}

func (m *TaskManager) DeleteAllTasks() {
	deletedIndexTasks := m.deleteAllIndexTasks()
	for _, t := range deletedIndexTasks {
		if t.Cancel != nil {
			t.Cancel()
		}
	}
	deletedAnalyzeTasks := m.deleteAllAnalyzeTasks()
	for _, t := range deletedAnalyzeTasks {
		if t.Cancel != nil {
			t.Cancel()
		}
	}
	for _, t := range m.deleteAllVectorClusterRefreshTasks() {
		if t.Cancel != nil {
			t.Cancel()
		}
	}
	for _, t := range m.deleteAllVectorClusterScoreTasks() {
		if t.Cancel != nil {
			t.Cancel()
		}
	}
	deletedStatsTasks := m.deleteAllStatsTasks()
	for _, t := range deletedStatsTasks {
		if t.Cancel != nil {
			t.Cancel()
		}
	}
}
