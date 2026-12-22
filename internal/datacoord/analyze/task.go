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
	"fmt"
	"math"
	"strings"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/samber/lo"
	"golang.org/x/exp/slices"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	globalTask "github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/datacoord/taskresource"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type analyzeTaskMeta interface {
	GetHealthySegment(context.Context, UniqueID) *meta.SegmentInfo
	GetCollection(UniqueID) *meta.CollectionInfo
	SelectSegments(context.Context, ...meta.SegmentFilter) []*meta.SegmentInfo
}

type analyzeTask struct {
	*indexpb.AnalyzeTask

	times *taskcommon.Times

	schema      *schemapb.CollectionSchema
	meta        analyzeTaskMeta
	analyzeMeta *AnalyzeMeta

	resource             taskresource.Cache
	canceled             atomic.Bool
	dropPending          atomic.Bool
	dropConfirmed        atomic.Bool
	lastDispatchedNodeID atomic.Int64
	retryPersistedNode   atomic.Int64
}

var (
	_ globalTask.Task                     = (*analyzeTask)(nil)
	_ globalTask.Cancelable               = (*analyzeTask)(nil)
	_ globalTask.DropConfirmable          = (*analyzeTask)(nil)
	_ globalTask.PendingWorkerDropChecker = (*analyzeTask)(nil)
)

func (at *analyzeTask) Cancel() {
	at.canceled.Store(true)
}

func (at *analyzeTask) IsCanceled() bool {
	return at.canceled.Load()
}

func (at *analyzeTask) trackedNodeID() int64 {
	if id := at.lastDispatchedNodeID.Load(); id > 0 {
		return id
	}
	if at.NodeID > 0 && at.GetState() != indexpb.JobState_JobStateInit {
		return at.NodeID
	}
	return 0
}

func (at *analyzeTask) HasPendingWorkerDrop() bool {
	return at.trackedNodeID() > 0
}

func (at *analyzeTask) hasPersistedRetryForCurrentNode() bool {
	trackedNode := at.trackedNodeID()
	return trackedNode > 0 && at.GetState() == indexpb.JobState_JobStateRetry && at.retryPersistedNode.Load() == trackedNode
}

func NewAnalyzeTask(t *indexpb.AnalyzeTask, mt analyzeTaskMeta, analyzeMeta *AnalyzeMeta) *analyzeTask {
	task := &analyzeTask{
		AnalyzeTask: t,
		times:       taskcommon.NewTimes(),
		meta:        mt,
		analyzeMeta: analyzeMeta,
	}
	if t.GetNodeID() > 0 {
		task.lastDispatchedNodeID.Store(t.GetNodeID())
		if t.GetState() == indexpb.JobState_JobStateRetry {
			task.retryPersistedNode.Store(t.GetNodeID())
		}
	}
	if mt != nil {
		if coll := mt.GetCollection(t.CollectionID); coll != nil {
			task.schema = coll.Schema
		}
	}

	return task
}

func (at *analyzeTask) SetTaskTime(timeType taskcommon.TimeType, time time.Time) {
	at.times.SetTaskTime(timeType, time)
}

func (at *analyzeTask) GetTaskTime(timeType taskcommon.TimeType) time.Time {
	return timeType.GetTaskTime(at.times)
}

func (at *analyzeTask) GetTaskVersion() int64 {
	return at.GetVersion()
}

func (at *analyzeTask) GetTaskType() taskcommon.Type {
	return taskcommon.Analyze
}

func (at *analyzeTask) GetTaskState() taskcommon.State {
	return at.State
}

// GetTaskResource prices the analyze by the vectors it trains on: the size of
// the clustering-key field in every input segment, by the one field-size rule
// every family uses (taskresource.EstimateFieldSize -- meta's binlog size
// first, the schema bound as the fallback, capped at the segment).
//
// Going through that rule rather than rows x dim x element width is what gives
// every vector type an answer. A sparse or array-of-vector clustering key has no
// dim to multiply, and the closed form answered 0 for it; that answer was never
// cached, so every scheduling round re-walked all of the task's input segments
// for as long as it was pending.
func (at *analyzeTask) GetTaskResource() taskcommon.Resource {
	return at.resource.Get(func() (taskcommon.Resource, bool) {
		// NewAnalyzeTask snapshots the schema, and the snapshot is empty when
		// the collection was not cached yet. Resolve it again here, or a task
		// built before the cache was warmed would be priced without its field
		// for its whole life.
		//
		// The result is deliberately not written back to at.schema: other code
		// reads that field without synchronization.
		schema := at.schema
		if schema == nil {
			if coll := at.meta.GetCollection(at.GetCollectionID()); coll != nil {
				schema = coll.Schema
			}
		}
		var fieldSize int64
		for _, segID := range at.GetSegmentIDs() {
			segment := at.meta.GetHealthySegment(context.TODO(), segID)
			if segment == nil {
				// The input is gone for good. CreateTaskOnWorker retires the
				// task, so its price only has to let it get there.
				return taskresource.Default(), false
			}
			fieldSize += taskresource.EstimateFieldSize(segment, schema, at.GetFieldID())
		}
		// Without the field in the schema the rule has answered with meta's
		// binlog size or the whole segment -- an upper bound, safe to place on.
		// It is not cached: the schema may not be warmed yet, and once it is the
		// field's own size replaces the bound.
		cacheable := typeutil.GetFieldByID(schema, at.GetFieldID()) != nil
		return taskresource.Analyze(fieldSize), cacheable
	})
}

func (at *analyzeTask) GetTaskSlot() int64 {
	return Params.DataCoordCfg.AnalyzeTaskSlotUsage.GetAsInt64()
}

func (at *analyzeTask) SetState(state indexpb.JobState, failReason string) {
	at.State = state
	at.FailReason = failReason
}

func (at *analyzeTask) UpdateStateWithMeta(state indexpb.JobState, failReason string) error {
	if err := at.analyzeMeta.UpdateState(at.GetTaskID(), state, failReason); err != nil {
		return err
	}
	at.SetState(state, failReason)
	return nil
}

func (at *analyzeTask) UpdateVersion(nodeID int64) error {
	if err := at.analyzeMeta.UpdateVersion(at.GetTaskID(), nodeID); err != nil {
		return err
	}
	at.Version++
	at.NodeID = nodeID
	return nil
}

func (at *analyzeTask) setJobInfo(result *workerpb.AnalyzeResult) error {
	if err := at.analyzeMeta.FinishTask(at.GetTaskID(), result); err != nil {
		return err
	}
	at.SetState(result.GetState(), result.GetFailReason())
	return nil
}

func (at *analyzeTask) updateStateAndNodeIDWithMeta(state indexpb.JobState, failReason string, nodeID int64) error {
	if err := at.analyzeMeta.UpdateStateAndNodeID(at.GetTaskID(), state, failReason, nodeID); err != nil {
		return err
	}
	at.SetState(state, failReason)
	at.NodeID = nodeID
	if state == indexpb.JobState_JobStateRetry && nodeID > 0 {
		at.retryPersistedNode.Store(nodeID)
	} else {
		at.retryPersistedNode.Store(0)
	}
	if nodeID <= 0 {
		at.lastDispatchedNodeID.Store(0)
		at.dropConfirmed.Store(false)
		at.dropPending.Store(false)
	}
	return nil
}

func (at *analyzeTask) resetTask(reason string) {
	if err := at.updateStateAndNodeIDWithMeta(indexpb.JobState_JobStateInit, reason, 0); err != nil {
		mlog.Warn(context.TODO(), "failed to reset analyze task state and nodeID",
			mlog.FieldTaskID(at.GetTaskID()), mlog.Err(err))
	}
}

func (at *analyzeTask) dropAndResetTaskOnWorker(cluster session.Cluster, reason string) {
	if !at.dropConfirmed.Load() {
		if trackedNode := at.trackedNodeID(); trackedNode > 0 {
			// Persist JobStateRetry for the CURRENT trackedNode BEFORE calling
			// DropAnalyze regardless of cancellation status so that if Cancel()
			// arrives in flight and DropAnalyze deletes the DN entry before
			// timing out (or DataCoord restarts), subsequent ticks skip
			// QueryAnalyze (avoiding ErrServiceInternal stalls) and retry
			// idempotent DropAnalyze.
			if !at.hasPersistedRetryForCurrentNode() {
				if err := at.updateStateAndNodeIDWithMeta(indexpb.JobState_JobStateRetry, reason, trackedNode); err != nil {
					mlog.Warn(context.TODO(), "failed to persist retry state before dropping analyze task",
						mlog.FieldTaskID(at.GetTaskID()), mlog.FieldNodeID(trackedNode), mlog.Err(err))
					return
				}
			}
			at.dropPending.Store(true)
		}
		if err := at.tryDropTaskOnWorker(cluster); err != nil {
			return
		}
		at.dropConfirmed.Store(true)
		at.dropPending.Store(false)
	}
	if at.IsCanceled() {
		if reason == "" {
			reason = at.FailReason
		}
		if reason == "" {
			reason = "analyze task canceled"
		}
		at.FailReason = reason
		if err := at.updateStateAndNodeIDWithMeta(indexpb.JobState_JobStateFailed, reason, 0); err != nil {
			mlog.Warn(context.TODO(), "failed to persist failed state for canceled analyze task",
				mlog.FieldTaskID(at.GetTaskID()), mlog.Err(err))
			return
		}
		return
	}
	at.resetTask(reason)
}

func (at *analyzeTask) CreateTaskOnWorker(nodeID int64, cluster session.Cluster, resource taskcommon.Resource) {
	ctx := context.TODO()
	log := mlog.With(mlog.FieldTaskID(at.GetTaskID()))

	if at.IsCanceled() {
		if trackedNode := at.trackedNodeID(); trackedNode > 0 {
			if at.dropConfirmed.Load() {
				if err := at.updateStateAndNodeIDWithMeta(indexpb.JobState_JobStateFailed, "analyze task canceled", 0); err != nil {
					log.Warn(context.TODO(), "failed to persist failed state for canceled analyze task after confirmed drop", mlog.Err(err))
				}
				return
			}
			// Persist (JobStateRetry, trackedNode) BEFORE setting dropPending or
			// issuing DropAnalyze. If KV persistence fails, return without
			// calling DropAnalyze so KV can never remain InProgress after the
			// DataNode entry has been deleted.
			if err := at.updateStateAndNodeIDWithMeta(indexpb.JobState_JobStateRetry, "analyze task canceled", trackedNode); err != nil {
				log.Warn(context.TODO(), "failed to persist retry state for canceled analyze task with pending worker drop; deferring drop",
					mlog.FieldNodeID(trackedNode), mlog.Err(err))
				return
			}
			at.dropPending.Store(true)
			return
		}
		if err := at.updateStateAndNodeIDWithMeta(indexpb.JobState_JobStateFailed, "analyze task canceled", 0); err != nil {
			log.Warn(context.TODO(), "failed to persist canceled state of analyze task", mlog.Err(err))
		}
		return
	}

	// If a previous CreateAnalyze/InProgress failure left an unconfirmed worker
	// drop on a prior node, persist JobStateRetry for that prior node, confirm
	// Drop, and atomically reset to (JobStateInit, NodeID=0) BEFORE dispatching
	// to a new worker so stale JobStateRetry never bleeds into the new attempt.
	if at.HasPendingWorkerDrop() {
		if !at.dropConfirmed.Load() && !at.hasPersistedRetryForCurrentNode() {
			if err := at.updateStateAndNodeIDWithMeta(indexpb.JobState_JobStateRetry, "retry before analyze redispatch", at.trackedNodeID()); err != nil {
				log.Warn(context.TODO(), "failed to persist retry state before dropping previous analyze worker",
					mlog.FieldNodeID(at.trackedNodeID()), mlog.Err(err))
				return
			}
		}
		if !at.dropConfirmed.Load() {
			if err := at.tryDropTaskOnWorker(cluster); err != nil {
				log.Warn(context.TODO(), "failed to confirm drop of previous analyze worker before redispatch",
					mlog.FieldNodeID(at.trackedNodeID()), mlog.Err(err))
				return
			}
			at.dropConfirmed.Store(true)
			at.dropPending.Store(false)
		}
		if at.IsCanceled() {
			if err := at.updateStateAndNodeIDWithMeta(indexpb.JobState_JobStateFailed, "analyze task canceled", 0); err != nil {
				log.Warn(context.TODO(), "failed to persist canceled state of analyze task after prior drop", mlog.Err(err))
			}
			return
		}
		if err := at.updateStateAndNodeIDWithMeta(indexpb.JobState_JobStateInit, "", 0); err != nil {
			log.Warn(context.TODO(), "failed to reset analyze task to Init after prior worker drop; deferring redispatch", mlog.Err(err))
			return
		}
	}

	// Check if task still exists in meta
	task := at.analyzeMeta.GetTask(at.GetTaskID())
	if task == nil {
		log.Info(context.TODO(), "analyze task has not exist in meta table, remove task")
		at.SetState(indexpb.JobState_JobStateNone, "analyze task has not exist in meta table")
		return
	}

	// Update task version
	if err := at.UpdateVersion(nodeID); err != nil {
		log.Warn(context.TODO(), "failed to update task version", mlog.Err(err))
		return
	}
	req := &workerpb.AnalyzeRequest{
		ClusterID:     Params.CommonCfg.ClusterPrefix.GetValue(),
		TaskID:        at.GetTaskID(),
		CollectionID:  task.CollectionID,
		PartitionID:   task.PartitionID,
		FieldID:       task.FieldID,
		FieldName:     task.FieldName,
		FieldType:     task.FieldType,
		Dim:           task.Dim,
		SegmentStats:  make(map[int64]*indexpb.SegmentStats),
		Version:       task.Version + 1,
		StorageConfig: meta.CreateStorageConfig(),
	}

	// Populate SegmentStats with binlog IDs and row counts from segment metadata.
	segments := at.meta.SelectSegments(ctx, meta.SegmentFilterFunc(func(info *meta.SegmentInfo) bool {
		return meta.IsSegmentHealthy(info) && slices.Contains(task.SegmentIDs, info.ID)
	}))
	segmentsMap := lo.SliceToMap(segments, func(t *meta.SegmentInfo) (int64, *meta.SegmentInfo) {
		return t.ID, t
	})

	totalSegmentsRows := int64(0)
	for _, segID := range task.SegmentIDs {
		info := segmentsMap[segID]
		if info == nil {
			log.Warn(context.TODO(), "analyze task is processing, but segment is nil, fail the task",
				mlog.FieldSegmentID(segID))
			if err := at.updateStateAndNodeIDWithMeta(indexpb.JobState_JobStateFailed,
				fmt.Sprintf("segmentInfo with ID: %d is nil", segID), 0); err != nil {
				// State is left untouched, so the scheduler re-enqueues the task and retries.
				log.Warn(context.TODO(), "failed to persist the failed state of the analyze task", mlog.Err(err))
			}
			return
		}
		totalSegmentsRows += info.GetNumOfRows()
		stats := &indexpb.SegmentStats{
			ID:      segID,
			NumRows: info.GetNumOfRows(),
		}
		// StorageV3 segments are read via manifest; V1 via logIDs. Exactly one.
		if manifest := info.GetManifestPath(); manifest != "" {
			stats.ManifestPath = manifest
		} else {
			stats.LogIDs = meta.GetBinLogIDs(info, task.FieldID)
		}
		req.SegmentStats[segID] = stats
	}

	// Extract dim from schema field TypeParams for vector clustering key.
	if at.schema != nil {
		for _, f := range at.schema.Fields {
			if f.FieldID == task.FieldID {
				dim, err := storage.GetDimFromParams(f.TypeParams)
				if err != nil {
					at.SetState(indexpb.JobState_JobStateInit, err.Error())
					return
				}
				req.Dim = int64(dim)

				// Calculate the number of clusters based on total data size.
				totalSegmentsRawDataSize := float64(totalSegmentsRows) * float64(dim) * typeutil.VectorTypeSize(task.FieldType)
				numClusters := int64(math.Ceil(totalSegmentsRawDataSize / (Params.DataCoordCfg.SegmentMaxSize.GetAsFloat() * 1024 * 1024 * Params.DataCoordCfg.ClusteringCompactionMaxSegmentSizeRatio.GetAsFloat())))
				if numClusters < Params.DataCoordCfg.ClusteringCompactionMinCentroidsNum.GetAsInt64() {
					log.Info(context.TODO(), "data size is too small, skip analyze task",
						mlog.Float64("raw data size", totalSegmentsRawDataSize),
						mlog.Int64("num clusters", numClusters),
						mlog.Int64("minimum num clusters required", Params.DataCoordCfg.ClusteringCompactionMinCentroidsNum.GetAsInt64()))
					if err := at.updateStateAndNodeIDWithMeta(indexpb.JobState_JobStateFinished, "", 0); err != nil {
						// State is left untouched, so the scheduler re-enqueues the task and retries.
						log.Warn(context.TODO(), "failed to persist the finished state of the analyze task", mlog.Err(err))
					}
					return
				}
				if numClusters > Params.DataCoordCfg.ClusteringCompactionMaxCentroidsNum.GetAsInt64() {
					numClusters = Params.DataCoordCfg.ClusteringCompactionMaxCentroidsNum.GetAsInt64()
				}
				req.NumClusters = numClusters
				break
			}
		}
	}

	req.MaxTrainSizeRatio = Params.DataCoordCfg.ClusteringCompactionMaxTrainSizeRatio.GetAsFloat()
	req.MinClusterSizeRatio = Params.DataCoordCfg.ClusteringCompactionMinClusterSizeRatio.GetAsFloat()
	req.MaxClusterSizeRatio = Params.DataCoordCfg.ClusteringCompactionMaxClusterSizeRatio.GetAsFloat()
	req.MaxClusterSize = Params.DataCoordCfg.ClusteringCompactionMaxClusterSize.GetAsSize()
	req.TaskSlot = Params.DataCoordCfg.AnalyzeTaskSlotUsage.GetAsInt64()

	if err := meta.WrapPluginContext(task.CollectionID, at.schema.GetProperties(), req); err != nil {
		log.Warn(context.TODO(), "failed to prepare analyze task plugin context", mlog.Err(err))
		return
	}

	if at.IsCanceled() {
		if err := at.updateStateAndNodeIDWithMeta(indexpb.JobState_JobStateFailed, "analyze task canceled", 0); err != nil {
			log.Warn(context.TODO(), "failed to persist canceled state of analyze task before dispatch", mlog.Err(err))
		}
		return
	}

	at.lastDispatchedNodeID.Store(nodeID)
	at.retryPersistedNode.Store(0)
	at.dropConfirmed.Store(false)
	at.dropPending.Store(false)

	var err error
	defer func() {
		if err != nil {
			log.Warn(context.TODO(), "assign analyze task to worker failed, try drop task on worker", mlog.Err(err))
			// Persist (JobStateRetry, nodeID) BEFORE compensatory DropAnalyze.
			// If this persistence fails (e.g. InProgress actually committed to
			// KV before timing out on reply), NEVER call DropAnalyze or set
			// dropPending — keep lastDispatchedNodeID intact so retries or a
			// restart never poll a deleted DataNode entry from KV=InProgress.
			if persistErr := at.updateStateAndNodeIDWithMeta(indexpb.JobState_JobStateRetry, err.Error(), nodeID); persistErr != nil {
				log.Warn(context.TODO(), "failed to persist retry state before compensatory analyze drop; deferring drop", mlog.Err(persistErr))
				return
			}
			at.dropPending.Store(true)
			if dropErr := at.tryDropTaskOnWorker(cluster); dropErr == nil {
				at.dropConfirmed.Store(true)
				at.dropPending.Store(false)
				if at.IsCanceled() {
					if saveErr := at.updateStateAndNodeIDWithMeta(indexpb.JobState_JobStateFailed, "analyze task canceled", 0); saveErr != nil {
						log.Warn(context.TODO(), "failed to persist failed state after compensatory analyze drop", mlog.Err(saveErr))
					}
				} else {
					if saveErr := at.updateStateAndNodeIDWithMeta(indexpb.JobState_JobStateInit, err.Error(), 0); saveErr != nil {
						log.Warn(context.TODO(), "failed to reset state after compensatory analyze drop", mlog.Err(saveErr))
					}
				}
			}
		}
	}()
	err = cluster.CreateAnalyze(nodeID, req, resource)
	if err != nil {
		log.Warn(context.TODO(), "assign analyze task to worker failed", mlog.Err(err))
		return
	}

	log.Info(context.TODO(), "analyze task assigned successfully")
	if err = at.UpdateStateWithMeta(indexpb.JobState_JobStateInProgress, ""); err != nil {
		log.Warn(context.TODO(), "failed to update task state to inProgress", mlog.Err(err))
		return
	}
	log.Info(context.TODO(), "update task state to inProgress successfully")
}

// isAnalyzeTaskNotFoundErr reports whether err is the exact DataNode
// queryAnalyzeTask missing-task status for taskID
// (internal/datanode/index_services.go: merr.WrapErrServiceInternalMsg("tasks '%v' not found", req.GetTaskIDs())).
// It deliberately refuses generic ErrServiceInternal errors or mismatches on taskID.
func isAnalyzeTaskNotFoundErr(err error, taskID int64) bool {
	if !errors.Is(err, merr.ErrServiceInternal) {
		return false
	}
	return strings.Contains(err.Error(), fmt.Sprintf("tasks '[%d]' not found", taskID))
}

func (at *analyzeTask) QueryTaskOnWorker(cluster session.Cluster) {
	log := mlog.With(
		mlog.FieldTaskID(at.GetTaskID()),
		mlog.FieldNodeID(at.trackedNodeID()),
	)

	// Fast paths for analyze tasks that have already committed to dropping the
	// worker entry (confirmed Drop waiting on KV persistence, or dropPending /
	// persisted JobStateRetry for the CURRENT trackedNode waiting on idempotent
	// Drop): never query the worker again (which would hit ErrServiceInternal
	// once the DN entry is gone).
	if at.dropConfirmed.Load() || at.dropPending.Load() || at.hasPersistedRetryForCurrentNode() {
		at.dropAndResetTaskOnWorker(cluster, at.FailReason)
		return
	}

	resp, err := cluster.QueryAnalyze(at.trackedNodeID(), &workerpb.QueryJobsRequest{
		ClusterID: Params.CommonCfg.ClusterPrefix.GetValue(),
		TaskIDs:   []int64{at.GetTaskID()},
	})
	if err != nil {
		log.Warn(context.TODO(), "query analyze task result from worker failed", mlog.Err(err))
		if at.IsCanceled() && !errors.Is(err, merr.ErrNodeNotFound) && !isAnalyzeTaskNotFoundErr(err, at.GetTaskID()) {
			// Transient network/timeout or generic ErrServiceInternal on a
			// plain InProgress canceled analyze task: keep polling until the
			// live worker finishes or deregisters.
			return
		}
		at.dropAndResetTaskOnWorker(cluster, err.Error())
		return
	}

	// Process query results
	for _, result := range resp.GetResults() {
		if result.GetTaskID() != at.GetTaskID() {
			continue
		}

		state := result.GetState()
		// Handle different task states
		switch state {
		case indexpb.JobState_JobStateFinished, indexpb.JobState_JobStateFailed:
			log.Info(context.TODO(), "query analyze task result success",
				mlog.String("state", state.String()),
				mlog.String("failReason", result.GetFailReason()))
			at.setJobInfo(result)
		case indexpb.JobState_JobStateRetry, indexpb.JobState_JobStateNone:
			log.Info(context.TODO(), "query analyze task result success",
				mlog.String("state", state.String()),
				mlog.String("failReason", result.GetFailReason()))
			at.dropAndResetTaskOnWorker(cluster, result.GetFailReason())
		}
		// Otherwise (inProgress or unissued/init), keep current state
		return
	}

	log.Warn(context.TODO(), "query analyze task info failed, worker does not have task info")
	if at.IsCanceled() {
		if err := at.updateStateAndNodeIDWithMeta(indexpb.JobState_JobStateFailed, "analyze result is not in info response", 0); err != nil {
			log.Warn(context.TODO(), "failed to persist failed state for canceled analyze task missing from worker response", mlog.Err(err))
		}
		return
	}
	at.resetTask("analyze result is not in info response")
}

func (at *analyzeTask) tryDropTaskOnWorker(cluster session.Cluster) error {
	nodeID := at.trackedNodeID()
	if nodeID <= 0 {
		return nil
	}
	log := mlog.With(
		mlog.FieldTaskID(at.GetTaskID()),
		mlog.FieldNodeID(nodeID),
	)

	if err := cluster.DropAnalyze(nodeID, at.GetTaskID()); err != nil {
		if errors.Is(err, merr.ErrNodeNotFound) {
			log.Info(context.TODO(), "analyze worker node already gone, treating drop as complete")
			return nil
		}
		log.Warn(context.TODO(), "failed to drop analyze task on worker", mlog.Err(err))
		return err
	}

	log.Info(context.TODO(), "dropped analyze task on worker successfully")
	return nil
}

func (at *analyzeTask) DropTaskOnWorkerWithError(cluster session.Cluster) error {
	if !at.HasPendingWorkerDrop() {
		return nil
	}
	if !at.dropConfirmed.Load() {
		if err := at.tryDropTaskOnWorker(cluster); err != nil {
			return err
		}
		at.dropConfirmed.Store(true)
		at.dropPending.Store(false)
	}
	if at.analyzeMeta != nil {
		if err := at.analyzeMeta.ClearNodeID(at.GetTaskID()); err != nil {
			mlog.Warn(context.TODO(), "failed to clear nodeID after analyze worker drop",
				mlog.FieldTaskID(at.GetTaskID()), mlog.Err(err))
			return err
		}
	}
	at.NodeID = 0
	at.lastDispatchedNodeID.Store(0)
	at.dropConfirmed.Store(false)
	at.dropPending.Store(false)
	return nil
}

func (at *analyzeTask) DropTaskOnWorker(cluster session.Cluster) {
	_ = at.DropTaskOnWorkerWithError(cluster)
}
