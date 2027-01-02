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

package stats

import (
	"context"
	"fmt"
	"path"
	"strings"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/pingcap/failpoint"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	globalTask "github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/datacoord/taskresource"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/pklookupfixture"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/etcd"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
)

type StatsTask struct {
	*indexpb.StatsTask

	ctx      context.Context
	taskSlot int64

	times *taskcommon.Times

	Meta          *meta.Meta
	statsTaskMeta *StatsTaskMeta
	handler       meta.Handler
	allocator     allocator.Allocator
	ievm          index.IndexEngineVersionManager

	resource taskresource.Cache

	// hadAmbiguousPublish records whether a previous publication attempt (or a
	// previous coordinator incarnation before restart) may have issued a write
	// whose outcome was unknown.
	hadAmbiguousPublish atomic.Bool

	// hadAmbiguousStateWrite records whether a previous JobStateFailed write
	// returned an ambiguous error (e.g. reply timeout after etcd commit). When
	// set, reconcileAmbiguousWrites reads the durable StatsTask first so we
	// never reset a durable Failed task to Init or re-enter SetJobInfo.
	hadAmbiguousStateWrite atomic.Bool

	// deferredReconcile marks that worker execution has finished and remaining
	// publication reconciliation is handed off to StatsInspector's independent
	// rate-limited reconciler so finishCheck releases statsSlots without
	// calling DropStats.
	deferredReconcile atomic.Bool
	onDeferReconcile  func(*StatsTask)
}

var (
	_ globalTask.Task                  = (*StatsTask)(nil)
	_ globalTask.PublishingTask        = (*StatsTask)(nil)
	_ globalTask.DeferredReconcileTask = (*StatsTask)(nil)
	_ globalTask.CoordinatorTask       = (*StatsTask)(nil)
)

var (
	errStatsResultStale     = errors.New("stale stats result")
	errStatsResultDiscarded = errors.New("discarded stats result")
)

func newStatsTask(t *indexpb.StatsTask,
	taskSlot int64,
	mt *meta.Meta,
	statsTaskMeta *StatsTaskMeta,
	handler meta.Handler,
	allocator allocator.Allocator,
	ievm index.IndexEngineVersionManager,
) *StatsTask {
	return &StatsTask{
		StatsTask:     t,
		taskSlot:      taskSlot,
		times:         taskcommon.NewTimes(),
		Meta:          mt,
		statsTaskMeta: statsTaskMeta,
		handler:       handler,
		allocator:     allocator,
		ievm:          ievm,
	}
}

func (st *StatsTask) GetTaskID() int64 {
	return st.TaskID
}

func (st *StatsTask) GetTaskType() taskcommon.Type {
	return taskcommon.Stats
}

func (st *StatsTask) GetTaskState() taskcommon.State {
	return st.GetState()
}

// GetTaskResource prices the fields read by the sub-job, or the whole segment for sort.
func (st *StatsTask) GetTaskResource() taskcommon.Resource {
	// Liveness can change after the estimate was cached.
	segment := st.Meta.GetHealthySegment(context.TODO(), st.GetSegmentID())
	if segment == nil || st.shouldDropExternalJSONStatsTask(segment) {
		return taskresource.Default()
	}
	return st.resource.Get(func() (taskcommon.Resource, bool) {
		var schema *schemapb.CollectionSchema
		if coll := st.Meta.GetCollection(segment.GetCollectionID()); coll != nil {
			schema = coll.Schema
		}
		job := st.GetSubJobType()
		size, _ := taskresource.StatsInputSizes(segment, schema, job)
		if job == indexpb.StatsSubJob_TextIndexJob || job == indexpb.StatsSubJob_JsonKeyIndexJob {
			return taskresource.DictionaryBuild(job, size), schema != nil
		}
		if size <= 0 {
			return taskresource.Default(), false
		}
		if job == indexpb.StatsSubJob_Sort {
			return taskresource.SortCompaction(size, schema, Params.CommonCfg.EnabledJSONKeyStats.GetAsBool()), schema != nil
		}
		return taskresource.Stats(size), schema != nil
	})
}

func (st *StatsTask) GetTaskSlot() int64 {
	return st.taskSlot
}

func (st *StatsTask) SetTaskTime(timeType taskcommon.TimeType, time time.Time) {
	st.times.SetTaskTime(timeType, time)
}

func (st *StatsTask) GetTaskTime(timeType taskcommon.TimeType) time.Time {
	return timeType.GetTaskTime(st.times)
}

func (st *StatsTask) GetTaskVersion() int64 {
	return st.GetVersion()
}

func (st *StatsTask) SetState(state indexpb.JobState, failReason string) {
	st.State = state
	st.FailReason = failReason
}

func (st *StatsTask) lifecycleContext() context.Context {
	if st.ctx != nil {
		return st.ctx
	}
	if st.statsTaskMeta != nil && st.statsTaskMeta.ctx != nil {
		return st.statsTaskMeta.ctx
	}
	if st.Meta != nil && st.Meta.Ctx != nil {
		return st.Meta.Ctx
	}
	return context.Background()
}

// opContextFrom derives a fresh timeout-bounded context for preparation work.
func (st *StatsTask) opContextFrom(base context.Context) (context.Context, context.CancelFunc) {
	if base == nil {
		base = st.lifecycleContext()
	}
	timeout := Params.DataCoordCfg.RequestTimeoutSeconds.GetAsDuration(time.Second)
	if timeout <= 0 {
		return context.WithCancel(base)
	}
	return context.WithTimeout(base, timeout)
}

// deferredTerminalDrainContext returns an independent bounded context for
// draining a background reconcileDeferredTask terminal state write (and its
// ambiguous-write catalog read-back) across Inspector.Stop(). Its timeout
// matches the active KV backend request timeout (TiKV or Etcd in milliseconds,
// mirroring mixCoordImpl.initKVCreator) with a 5s floor.
func deferredTerminalDrainContext() (context.Context, context.CancelFunc) {
	var timeout time.Duration
	if Params.MetaStoreCfg.MetaStoreType.GetValue() == util.MetaStoreTypeTiKV {
		timeout = Params.TiKVCfg.RequestTimeout.GetAsDuration(time.Millisecond)
	} else {
		timeout = Params.EtcdCfg.RequestTimeout.GetAsDuration(time.Millisecond)
	}
	if timeout < 5*time.Second {
		timeout = 5 * time.Second
	}
	return context.WithTimeout(context.Background(), timeout)
}

func (st *StatsTask) persistDeferredTerminalState(state indexpb.JobState, failReason string) bool {
	drainCtx, drainCancel := deferredTerminalDrainContext()
	err := st.updateStateWithMeta(drainCtx, state, failReason)
	drainCancel()
	if err == nil {
		return true
	}
	if !isDefinitivelyNotCommittedError(err) {
		st.hadAmbiguousStateWrite.Store(true)
		checkCtx, checkCancel := deferredTerminalDrainContext()
		terminal, _ := st.reconcileAmbiguousWrites(checkCtx)
		checkCancel()
		if terminal && (st.GetState() == indexpb.JobState_JobStateFinished || st.GetState() == indexpb.JobState_JobStateFailed) {
			return true
		}
	}
	if st.GetTaskState() == taskcommon.Retry && isTransientStatsPublishError(err) {
		st.SetState(indexpb.JobState_JobStateInProgress, st.FailReason)
	}
	return false
}

// persistTerminalState writes a terminal task state (JobStateFinished or
// JobStateFailed) using ctx (the task lifecycle context). On an ambiguous
// failure, it marks hadAmbiguousStateWrite so the next check/reconcile round
// reconciles against durable catalog before querying or resetting.
func (st *StatsTask) persistTerminalState(ctx context.Context, state indexpb.JobState, failReason string) bool {
	if ctx == nil {
		ctx = st.lifecycleContext()
	}
	err := st.updateStateWithMeta(ctx, state, failReason)
	if err == nil {
		return true
	}
	if !isDefinitivelyNotCommittedError(err) {
		st.hadAmbiguousStateWrite.Store(true)
	}
	if st.GetTaskState() == taskcommon.Retry && isTransientStatsPublishError(err) {
		st.SetState(indexpb.JobState_JobStateInProgress, st.FailReason)
	}
	return false
}

func (st *StatsTask) UpdateStateWithMeta(state indexpb.JobState, failReason string) error {
	return st.updateStateWithMeta(st.lifecycleContext(), state, failReason)
}

func (st *StatsTask) updateStateWithMeta(ctx context.Context, state indexpb.JobState, failReason string) error {
	if ctx == nil {
		ctx = st.lifecycleContext()
	}
	if err := st.statsTaskMeta.UpdateTaskStateWithContext(ctx, st.GetTaskID(), state, failReason); err != nil {
		mlog.Warn(ctx, "update stats task state failed", mlog.FieldTaskID(st.GetTaskID()),
			mlog.String("state", state.String()), mlog.String("failReason", failReason),
			mlog.Err(err))
		return err
	}
	st.SetState(state, failReason)
	if state == indexpb.JobState_JobStateInit {
		st.NodeID = 0
	}
	return nil
}

func (st *StatsTask) UpdateTaskVersion(nodeID int64) error {
	if err := st.statsTaskMeta.UpdateVersion(st.GetTaskID(), nodeID); err != nil {
		return err
	}
	st.Version++
	st.NodeID = nodeID
	return nil
}

func (st *StatsTask) ShouldDeferReconcile() bool {
	return st.deferredReconcile.Load()
}

func (st *StatsTask) OnDeferredReconcileRemoved() {
	if st.onDeferReconcile != nil {
		st.onDeferReconcile(st)
	}
}

func (st *StatsTask) resetTask(ctx context.Context, reason string) {
	// Reset state to Init using the lifecycle/caller cancellation context rather
	// than a short preparation timeout so KV's own timeout governs durability.
	if ctx == nil {
		ctx = st.lifecycleContext()
	}
	if terminal, retry := st.reconcileAmbiguousWrites(ctx); terminal || retry {
		return
	}
	st.updateStateWithMeta(ctx, indexpb.JobState_JobStateInit, reason)
}

func (st *StatsTask) dropAndResetTaskOnWorker(ctx context.Context, cluster session.Cluster, reason string) {
	if err := st.tryDropTaskOnWorkerWithContext(ctx, cluster); err != nil {
		return
	}
	st.resetTask(ctx, reason)
}

// CanCompleteOnCoordinator reads only cached metadata before worker admission.
func (st *StatsTask) CanCompleteOnCoordinator() bool {
	segment := st.Meta.GetHealthySegment(st.lifecycleContext(), st.GetSegmentID())
	return segment == nil || st.shouldDropExternalJSONStatsTask(segment)
}

// A failed metadata write leaves the task Init for scheduler retry/backoff.
func (st *StatsTask) CompleteOnCoordinator(ctx context.Context, _ session.Cluster) globalTask.CoordinatorResult {
	return st.retireObsolete(ctx, st.Meta.GetHealthySegment(ctx, st.GetSegmentID()))
}

// Dispatch repeats the same check to cover a drop after placement.
func (st *StatsTask) retireObsolete(ctx context.Context, segment *meta.SegmentInfo) globalTask.CoordinatorResult {
	reason := ""
	if segment == nil {
		reason = "segment is not healthy"
	} else if st.shouldDropExternalJSONStatsTask(segment) {
		reason = "external json stats task is no longer buildable"
	}
	if reason == "" {
		return globalTask.LocalNeedsWorker
	}
	if err := st.statsTaskMeta.DropStatsTask(ctx, st.GetTaskID()); err != nil {
		mlog.Warn(ctx, "remove obsolete stats task failed, will retry later", mlog.FieldTaskID(st.GetTaskID()), mlog.Err(err))
		return globalTask.LocalRetry
	}
	st.SetState(indexpb.JobState_JobStateNone, reason)
	return globalTask.LocalCompleted
}

func (st *StatsTask) CreateTaskOnWorker(nodeID int64, cluster session.Cluster, resource taskcommon.Resource) {
	baseCtx := st.lifecycleContext()
	prepCtx, prepCancel := st.opContextFrom(baseCtx)
	defer prepCancel()

	log := mlog.With(
		mlog.FieldTaskID(st.GetTaskID()),
		mlog.FieldSegmentID(st.GetSegmentID()),
		mlog.Int64("targetSegmentID", st.GetTargetSegmentID()),
		mlog.String("subJobType", st.GetSubJobType().String()),
	)

	// Handle empty segment case
	segment := st.Meta.GetHealthySegment(baseCtx, st.GetSegmentID())
	if st.retireObsolete(baseCtx, segment) != globalTask.LocalNeedsWorker {
		return
	}

	if segment.GetNumOfRows() == 0 {
		if err := st.handleEmptySegment(baseCtx); err != nil {
			log.Warn(baseCtx, "failed to handle empty segment", mlog.Err(err))
		}
		return
	}

	// Update task version
	if err := st.UpdateTaskVersion(nodeID); err != nil {
		log.Warn(prepCtx, "failed to update stats task version", mlog.Err(err))
		return
	}

	// Prepare request
	req, err := st.prepareJobRequest(prepCtx, segment)
	if err != nil {
		log.Warn(prepCtx, "failed to prepare stats request", mlog.Err(err))
		st.resetTask(baseCtx, err.Error())
		return
	}

	// Execute task creation
	if err = cluster.CreateStats(nodeID, req, resource); err != nil {
		log.Warn(baseCtx, "failed to create stats task on worker", mlog.Err(err))
		_ = st.tryDropTaskOnWorker(cluster)
		st.resetTask(baseCtx, err.Error())
		return
	}
	log.Info(baseCtx, "assign stats task to worker successfully", mlog.FieldTaskID(st.GetTaskID()))

	// Persist InProgress with the task's lifecycle context so KV uses its own
	// request timeout instead of inheriting or being truncated by a short
	// preparation RequestTimeoutSeconds budget after CreateStats succeeded.
	if err = st.updateStateWithMeta(baseCtx, indexpb.JobState_JobStateInProgress, ""); err != nil {
		log.Warn(baseCtx, "failed to update stats task state to InProgress", mlog.Err(err))
		if dropErr := st.tryDropTaskOnWorker(cluster); dropErr != nil {
			// The worker accepted this attempt and DropStats was not confirmed.
			// Keep the task InProgress in memory so the scheduler polls this
			// worker instead of releasing the slot and dispatching a duplicate
			// attempt to another DataNode.
			log.Warn(baseCtx, "failed to drop accepted stats task after InProgress state write failed, keeping task in progress for polling",
				mlog.Err(dropErr))
			st.SetState(indexpb.JobState_JobStateInProgress, "")
			return
		}
		st.resetTask(baseCtx, err.Error())
		return
	}

	log.Info(baseCtx, "stats task update state to InProgress successfully", mlog.Int64("task version", st.GetVersion()))
}

func (st *StatsTask) shouldDropExternalJSONStatsTask(segment *meta.SegmentInfo) bool {
	if st.GetSubJobType() != indexpb.StatsSubJob_JsonKeyIndexJob || meta.CanBuildExternalJSONKeyIndex(segment) {
		return false
	}
	if st.Meta == nil {
		return false
	}
	// External-table source data may stay unchanged, so the segment may never
	// become dropped. Drop unrebuildable reloaded JSON stats tasks immediately
	// instead of relying on dropped-segment GC to unblock future scheduling.
	collection := st.Meta.GetCollection(segment.GetCollectionID())
	return collection != nil && collection.IsExternal()
}

func (st *StatsTask) QueryTaskOnWorker(cluster session.Cluster) {
	if publish := st.QueryTaskForPublication(cluster); publish != nil {
		publish()
	}
}

func (st *StatsTask) QueryTaskForPublication(cluster session.Cluster) func() {
	ctx := st.lifecycleContext()
	log := mlog.With(
		mlog.FieldTaskID(st.GetTaskID()),
		mlog.FieldSegmentID(st.GetSegmentID()),
		mlog.FieldNodeID(st.NodeID),
	)

	// Reconcile any prior ambiguous Failed state write or Op 1 pending cleanup
	// write BEFORE inspecting segment liveness, querying the worker, or
	// resetting on worker errors (e.g. ErrNodeNotFound / Retry / None).
	if terminal, retry := st.reconcileAmbiguousWrites(ctx); terminal || retry {
		return nil
	}

	// The segment may have been dropped (collection/partition drop, compaction)
	// while the task is in flight. Cancel the worker-side job instead of
	// letting it finish stats nobody will read.
	if st.Meta.GetHealthySegment(ctx, st.GetSegmentID()) == nil {
		log.Info(ctx, "segment dropped while stats task in progress, aborting")
		st.abortForDroppedSegment(ctx, cluster)
		return nil
	}

	// Query task status
	results, err := queryStatsOnWorker(ctx, cluster, st.NodeID, &workerpb.QueryJobsRequest{
		ClusterID: Params.CommonCfg.ClusterPrefix.GetValue(),
		TaskIDs:   []int64{st.GetTaskID()},
	})
	if ctx.Err() != nil {
		return nil
	}
	if err != nil {
		log.Warn(ctx, "query stats task result failed", mlog.Err(err))
		st.dropAndResetTaskOnWorker(ctx, cluster, err.Error())
		return nil
	}

	// Process query results
	for _, result := range results.GetResults() {
		if result.GetTaskID() != st.GetTaskID() {
			continue
		}

		state := result.GetState()
		// Handle different task states
		switch state {
		case indexpb.JobState_JobStateFinished:
			failpoint.Inject("holdPKLookupStats", func(value failpoint.Value) {
				if pklookupfixture.HoldStats(value, st.StatsTask, result) {
					failpoint.Return(nil)
				}
			})
			return func() {
				st.publishFinishedResult(st.lifecycleContext(), cluster, result)
			}
		case indexpb.JobState_JobStateRetry, indexpb.JobState_JobStateNone:
			st.dropAndResetTaskOnWorker(ctx, cluster, result.GetFailReason())
		case indexpb.JobState_JobStateFailed:
			return func() {
				stateCtx := st.lifecycleContext()
				if stateCtx.Err() != nil {
					return
				}
				st.persistTerminalState(stateCtx, state, result.GetFailReason())
			}
		}
		// Otherwise (inProgress or unissued/init), keep InProgress state
		return nil
	}

	log.Warn(ctx, "task not found in results")
	st.resetTask(ctx, "task not found in results")
	return nil
}

func isDefinitivelyNotCommittedError(err error) bool {
	if err == nil {
		return false
	}
	var commitErr *packed.ManifestCommitError
	if errors.As(err, &commitErr) {
		return commitErr.Outcome == packed.ManifestNotCommitted
	}
	return isEtcdRequestTooLargeError(err)
}

func queryStatsOnWorker(ctx context.Context, cluster session.Cluster, nodeID int64, req *workerpb.QueryJobsRequest) (*workerpb.StatsResults, error) {
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if csc, ok := cluster.(session.ContextStatsCluster); ok {
		return csc.QueryStatsWithContext(ctx, nodeID, req)
	}
	return cluster.QueryStats(nodeID, req)
}

func dropStatsOnWorker(ctx context.Context, cluster session.Cluster, nodeID, taskID int64) error {
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	if csc, ok := cluster.(session.ContextStatsCluster); ok {
		return csc.DropStatsWithContext(ctx, nodeID, taskID)
	}
	return cluster.DropStats(nodeID, taskID)
}

// reconcileAmbiguousWrites resolves prior ambiguous JobStateFailed writes
// against durable catalog before any worker query, segment drop abort,
// resetTask, or SetJobInfo runs.
//
// Returns:
//   - terminal=true when the task is now durably terminal (Failed/Finished/None)
//     and synced into memory; the caller must stop immediately without resetting
//     or re-entering SetJobInfo.
//   - retry=true when durable reconciliation failed transiently; the task stays
//     InProgress so the next check tick retries reconciliation safely.
func (st *StatsTask) reconcileAmbiguousWrites(ctx context.Context) (terminal bool, retry bool) {
	if st.statsTaskMeta == nil || !st.hadAmbiguousStateWrite.Load() {
		return false, false
	}
	if ctx == nil {
		ctx = st.lifecycleContext()
	}
	keepInProgress := func() {
		if st.GetTaskState() == taskcommon.Retry {
			st.SetState(indexpb.JobState_JobStateInProgress, st.FailReason)
		}
	}

	durableTask, getErr := st.statsTaskMeta.GetDurableStatsTask(ctx, st.GetTaskID())
	if getErr != nil {
		if errors.Is(getErr, merr.ErrIoKeyNotFound) {
			st.hadAmbiguousStateWrite.Store(false)
			st.SetState(indexpb.JobState_JobStateNone, "stats task removed from catalog")
			return true, false
		}
		mlog.Warn(ctx, "failed to reconcile ambiguous stats task state write; keeping task in progress",
			mlog.FieldTaskID(st.GetTaskID()), mlog.Err(getErr))
		keepInProgress()
		return false, true
	}
	switch durableTask.GetState() {
	case indexpb.JobState_JobStateFailed:
		st.statsTaskMeta.SyncTaskFromCatalog(durableTask)
		st.SetState(indexpb.JobState_JobStateFailed, durableTask.GetFailReason())
		st.hadAmbiguousStateWrite.Store(false)
		return true, false
	case indexpb.JobState_JobStateFinished:
		st.statsTaskMeta.SyncTaskFromCatalog(durableTask)
		st.SetState(indexpb.JobState_JobStateFinished, durableTask.GetFailReason())
		st.hadAmbiguousStateWrite.Store(false)
		return true, false
	default:
		st.hadAmbiguousStateWrite.Store(false)
		return false, false
	}
}

func (st *StatsTask) publishFinishedResult(ctx context.Context, cluster session.Cluster, result *workerpb.StatsResult) {
	if ctx != nil && ctx.Err() != nil {
		return
	}
	if terminal, retry := st.reconcileAmbiguousWrites(ctx); terminal || retry {
		return
	}
	if ctx != nil && ctx.Err() != nil {
		return
	}

	// Publish using the task lifecycle context (matching index/task.go's
	// it.meta.Ctx) without imposing a short RequestTimeoutSeconds cap on KV
	// writes or manifest lock waits. globalTaskScheduler.Stop() drains admitted
	// publications via publishWG.Wait() before statsInspector.Stop() cancels
	// the lifecycle context.
	err := st.SetJobInfo(ctx, result)
	if errors.Is(err, errStatsResultStale) {
		st.discardRejectedStatsResult(ctx, cluster, result, "stale stats result discarded")
		return
	}
	if errors.Is(err, errStatsResultDiscarded) {
		st.discardRejectedStatsResult(ctx, cluster, result, "stats result discarded")
		return
	}
	if err != nil {
		if isPermanentUncommittedStatsPublishError(err) {
			if st.hadAmbiguousPublish.Load() || st.shouldCleanupRejectedStatsResultFiles() {
				// Prior ambiguous publish OR active external-table V3 task:
				// Never mark Failed, never delete files, never mutate Segment
				// cache, and never drop the worker job. When StatsInspector
				// wired a deferred reconciler, hand off to it so finishCheck
				// releases statsSlots while keeping durable InProgress and
				// HasStatsTask deduplication across restarts.
				if st.onDeferReconcile != nil {
					mlog.Warn(ctx, "permanent uncommitted stats error; deferring to rate-limited background reconciler to release execution slot",
						mlog.FieldTaskID(st.GetTaskID()), mlog.FieldSegmentID(st.GetSegmentID()),
						mlog.Bool("hadAmbiguousPublish", st.hadAmbiguousPublish.Load()),
						mlog.Bool("external", st.shouldCleanupRejectedStatsResultFiles()),
						mlog.Err(err))
					st.SetState(indexpb.JobState_JobStateInProgress, st.FailReason)
					st.deferredReconcile.Store(true)
					return
				}
				mlog.Warn(ctx, "permanent uncommitted stats error; keeping task in progress conservatively",
					mlog.FieldTaskID(st.GetTaskID()), mlog.FieldSegmentID(st.GetSegmentID()), mlog.Err(err))
				if st.GetTaskState() == taskcommon.Retry {
					st.SetState(indexpb.JobState_JobStateInProgress, st.FailReason)
				}
				return
			}

			if ctx.Err() != nil {
				return
			}
			mlog.Warn(ctx, "stats result publication failed permanently without commit, marking task failed",
				mlog.FieldTaskID(st.GetTaskID()), mlog.FieldSegmentID(st.GetSegmentID()), mlog.Err(err))

			st.persistTerminalState(ctx, indexpb.JobState_JobStateFailed, err.Error())
			return
		}
		if !isDefinitivelyNotCommittedError(err) {
			st.hadAmbiguousPublish.Store(true)
		}
		// Keep the worker result for the next poll on transient or ambiguous
		// failures. In particular, a recovered Retry task must not be sent back
		// to dispatch for transient publication errors, while permanent or
		// unrecoverable failures preserve Retry re-dispatch semantics.
		if st.GetTaskState() == taskcommon.Retry && isTransientStatsPublishError(err) {
			st.SetState(indexpb.JobState_JobStateInProgress, st.FailReason)
		}
		return
	}
	st.persistTerminalState(ctx, result.GetState(), result.GetFailReason())
}

// reconcileDeferredTask executes one rate-limited background reconciliation
// pass for a task handed off from globalTaskScheduler (hadAmbiguousPublish ==
// true or external-table V3 permanent uncommitted rejection). It runs
// completely outside statsSlots and GC, propagates ctx cancellation to
// QueryStats/SetJobInfo/state writes without chaining follow-up RPCs on cancel,
// and drains terminal DropTaskOnWorker under its independent bounded
// RequestTimeoutSeconds budget (matching baseline globalTaskScheduler.finishCheck)
// once JobStateFinished/JobStateFailed has persisted.
//
// Returns:
//   - done=true when the task can leave the deferred reconciler set;
//   - requeue!=nil when the worker result is confirmed gone and the task was
//     reset back to Init for re-enqueueing into globalTaskScheduler.
func (st *StatsTask) reconcileDeferredTask(ctx context.Context, cluster session.Cluster) (done bool, requeue *StatsTask) {
	if ctx == nil {
		ctx = st.lifecycleContext()
	}
	if ctx.Err() != nil {
		return false, nil
	}
	if terminal, retry := st.reconcileAmbiguousWrites(ctx); terminal {
		if cluster != nil &&
			(st.GetState() == indexpb.JobState_JobStateFailed || st.GetState() == indexpb.JobState_JobStateFinished) {
			st.DropTaskOnWorker(cluster)
		}
		return true, nil
	} else if retry {
		return false, nil
	}
	if ctx.Err() != nil {
		return false, nil
	}

	if st.Meta != nil && st.Meta.GetHealthySegment(ctx, st.GetSegmentID()) == nil {
		if cluster == nil || ctx.Err() != nil {
			return false, nil
		}
		st.abortForDroppedSegment(ctx, cluster)
		return st.GetState() == indexpb.JobState_JobStateNone, nil
	}

	if cluster == nil || ctx.Err() != nil {
		return false, nil
	}

	results, err := queryStatsOnWorker(ctx, cluster, st.NodeID, &workerpb.QueryJobsRequest{
		ClusterID: Params.CommonCfg.ClusterPrefix.GetValue(),
		TaskIDs:   []int64{st.GetTaskID()},
	})
	if ctx.Err() != nil {
		// Never chain DropStats, resetTask, or SetJobInfo after cancellation.
		return false, nil
	}
	if err != nil {
		st.dropAndResetTaskOnWorker(ctx, cluster, err.Error())
		return st.handleDeferredAfterReset(ctx, cluster)
	}

	for _, result := range results.GetResults() {
		if result.GetTaskID() != st.GetTaskID() {
			continue
		}
		switch result.GetState() {
		case indexpb.JobState_JobStateFinished:
			if ctx.Err() != nil {
				return false, nil
			}
			pubErr := st.SetJobInfo(ctx, result)
			if errors.Is(pubErr, errStatsResultStale) {
				st.discardRejectedStatsResult(ctx, cluster, result, "stale stats result discarded")
				return st.GetState() == indexpb.JobState_JobStateNone, nil
			}
			if errors.Is(pubErr, errStatsResultDiscarded) {
				st.discardRejectedStatsResult(ctx, cluster, result, "stats result discarded")
				return st.GetState() == indexpb.JobState_JobStateNone, nil
			}
			if pubErr != nil {
				if ctx.Err() != nil {
					return false, nil
				}
				mlog.Warn(ctx, "deferred stats reconciliation SetJobInfo still failing; will retry on next tick",
					mlog.FieldTaskID(st.GetTaskID()), mlog.FieldSegmentID(st.GetSegmentID()), mlog.Err(pubErr))
				return false, nil
			}
			if !st.persistDeferredTerminalState(indexpb.JobState_JobStateFinished, "") {
				return false, nil
			}
			st.DropTaskOnWorker(cluster)
			return true, nil
		case indexpb.JobState_JobStateFailed:
			if ctx.Err() != nil {
				return false, nil
			}
			if !st.persistDeferredTerminalState(indexpb.JobState_JobStateFailed, result.GetFailReason()) {
				return false, nil
			}
			st.DropTaskOnWorker(cluster)
			return true, nil
		case indexpb.JobState_JobStateRetry, indexpb.JobState_JobStateNone:
			if ctx.Err() != nil {
				return false, nil
			}
			st.dropAndResetTaskOnWorker(ctx, cluster, result.GetFailReason())
			return st.handleDeferredAfterReset(ctx, cluster)
		default:
			return false, nil
		}
	}

	if ctx.Err() != nil {
		return false, nil
	}
	st.resetTask(ctx, "task not found in results")
	return st.handleDeferredAfterReset(ctx, cluster)
}

func (st *StatsTask) handleDeferredAfterReset(ctx context.Context, cluster session.Cluster) (done bool, requeue *StatsTask) {
	if ctx.Err() != nil {
		return false, nil
	}
	switch st.GetState() {
	case indexpb.JobState_JobStateInit:
		st.deferredReconcile.Store(false)
		return true, st
	case indexpb.JobState_JobStateFailed, indexpb.JobState_JobStateFinished:
		if cluster != nil {
			st.DropTaskOnWorker(cluster)
		}
		return true, nil
	case indexpb.JobState_JobStateNone:
		return true, nil
	default:
		return false, nil
	}
}

func isEtcdRequestTooLargeError(err error) bool {
	return errors.Is(err, rpctypes.ErrRequestTooLarge) ||
		(errors.Is(err, merr.ErrIoFailed) && strings.Contains(err.Error(), rpctypes.ErrRequestTooLarge.Error()))
}

// isPermanentUncommittedStatsPublishError reports whether a SetJobInfo failure
// is definitively permanent and could not have committed metadata.
//
// For V3 manifest commits, ManifestCommitOutcome is checked first because
// outcome (NOT_COMMITTED vs UNKNOWN vs COMMITTED) is orthogonal to
// retryability: an UNKNOWN outcome must NEVER be treated as uncommitted even
// when carrying ErrLoonPermanent.
//
// Outside a ManifestCommitError, only definitively pre-proposal / pre-commit
// permanent errors (such as etcd request-size rejection or InputError) qualify;
// a bare ErrLoonPermanent without a NOT_COMMITTED proof is treated as ambiguous.
func isPermanentUncommittedStatsPublishError(err error) bool {
	if err == nil {
		return false
	}
	var commitErr *packed.ManifestCommitError
	if errors.As(err, &commitErr) {
		if commitErr.Outcome != packed.ManifestNotCommitted {
			return false
		}
		if isTransientStatsPublishError(err) || errors.Is(err, context.Canceled) {
			return false
		}
		return isEtcdRequestTooLargeError(err) ||
			!retry.IsRecoverable(err) ||
			merr.GetErrorType(err) == merr.InputError ||
			merr.IsNonRetryableErr(err) ||
			(errors.Is(err, objectstorage.ErrLoonPermanent) && !errors.Is(err, objectstorage.ErrLoonTransient))
	}
	if isTransientStatsPublishError(err) || errors.Is(err, context.Canceled) {
		return false
	}
	if isEtcdRequestTooLargeError(err) {
		return true
	}
	if !retry.IsRecoverable(err) {
		return true
	}
	if merr.GetErrorType(err) == merr.InputError || merr.IsNonRetryableErr(err) {
		return true
	}
	return false
}

// isTransientStatsPublishError reports whether a failed publication should keep
// a recovered Retry task InProgress so the next poll retries publication
// instead of re-dispatching. Permanent errors preserve Retry re-dispatch.
func isTransientStatsPublishError(err error) bool {
	if err == nil || !retry.IsRecoverable(err) {
		return false
	}
	// Request-size rejections wrapped as ErrIoFailed are permanent, not transient.
	if isEtcdRequestTooLargeError(err) {
		return false
	}
	if merr.GetErrorType(err) == merr.InputError || merr.IsNonRetryableErr(err) {
		return false
	}
	return errors.Is(err, objectstorage.ErrLoonTransient) ||
		merr.IsRetryableErr(err) ||
		etcd.IsRetriableEtcdErr(err) ||
		errors.Is(err, context.DeadlineExceeded)
}

// abortForDroppedSegment cancels an in-flight stats task whose origin segment
// is gone: drop the job on the worker first, then remove the task meta. Either
// step failing leaves the task InProgress so the next check round retries.
// Files the worker already uploaded are reclaimed by the orphan binlog scans.
func (st *StatsTask) abortForDroppedSegment(ctx context.Context, cluster session.Cluster) {
	if err := st.tryDropTaskOnWorkerWithContext(ctx, cluster); err != nil {
		return
	}
	if err := st.statsTaskMeta.DropStatsTask(ctx, st.GetTaskID()); err != nil {
		mlog.Warn(ctx, "remove stats task of dropped segment failed, will retry later",
			mlog.FieldTaskID(st.GetTaskID()), mlog.FieldSegmentID(st.GetSegmentID()), mlog.Err(err))
		return
	}
	st.SetState(indexpb.JobState_JobStateNone, "segment is not healthy")
}

func (st *StatsTask) tryDropTaskOnWorker(cluster session.Cluster) error {
	return st.tryDropTaskOnWorkerWithContext(context.Background(), cluster)
}

func (st *StatsTask) tryDropTaskOnWorkerWithContext(ctx context.Context, cluster session.Cluster) error {
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	log := mlog.With(
		mlog.FieldTaskID(st.GetTaskID()),
		mlog.FieldSegmentID(st.GetSegmentID()),
		mlog.FieldNodeID(st.NodeID),
	)

	err := dropStatsOnWorker(ctx, cluster, st.NodeID, st.GetTaskID())
	if err != nil && !errors.Is(err, merr.ErrNodeNotFound) {
		log.Warn(ctx, "failed to drop stats task on worker", mlog.Err(err))
		return err
	}

	log.Info(ctx, "stats task dropped successfully")
	return nil
}

func (st *StatsTask) discardRejectedStatsResult(parentCtx context.Context, cluster session.Cluster, result *workerpb.StatsResult, reason string) {
	log := mlog.With(
		mlog.FieldTaskID(st.GetTaskID()),
		mlog.FieldSegmentID(st.GetSegmentID()),
		mlog.String("subJobType", st.GetSubJobType().String()),
	)

	// Step 1: Drop the worker result FIRST under its own independent baseline
	// RequestTimeoutSeconds budget. If DropStats fails (other than
	// ErrNodeNotFound), return immediately without deleting any files so a
	// retry can never re-read or publish already-deleted files.
	if err := st.tryDropTaskOnWorker(cluster); err != nil {
		log.Warn(st.lifecycleContext(), "failed to drop rejected stats task on worker", mlog.Err(err))
		return
	}

	// Step 2: With the worker result removed and HasStatsTask still blocking
	// rebuilds, perform best-effort external-table file cleanup under its own
	// fresh RequestTimeoutSeconds budget so slow object storage never steals
	// budget from Step 1 or Step 3.
	if st.shouldCleanupRejectedStatsResultFiles() {
		// Do not defer rejected V3 stats cleanup to dropped-segment GC for
		// external collections. External collection segments are patched only
		// when the source changes; if the source stays stable, the segment can
		// remain active forever and stale stats files would never be removed by
		// dropped-segment GC. Keep this best-effort deletion external-only so
		// internal collections continue to rely on existing GC ownership rules.
		cleanupCtx, cleanupCancel := st.opContextFrom(context.Background())
		st.cleanupRejectedStatsResultFiles(cleanupCtx, result)
		cleanupCancel()
	}

	// Step 3: Delete the catalog task record under the task lifecycle context
	// so prior worker/storage latency never expires the KV write.
	kvCtx := st.lifecycleContext()
	if err := st.statsTaskMeta.DropStatsTask(kvCtx, st.GetTaskID()); err != nil {
		log.Warn(kvCtx, "failed to drop rejected stats task meta", mlog.Err(err))
		return
	}

	// Step 4: The segment changed under the task; check it again against
	// current meta unless shutdown has already canceled parentCtx.
	if parentCtx == nil || parentCtx.Err() == nil {
		meta.NotifySegmentStatsBuild(st.GetSegmentID())
	}
	st.SetState(indexpb.JobState_JobStateNone, reason)
	log.Info(kvCtx, "discard rejected stats result", mlog.String("reason", reason))
}

func (st *StatsTask) shouldCleanupRejectedStatsResultFiles() bool {
	if st.Meta == nil {
		return false
	}
	collection := st.Meta.GetCollection(st.GetCollectionID())
	if collection == nil {
		return false
	}
	return collection.IsExternal()
}

func (st *StatsTask) cleanupRejectedStatsResultFiles(ctx context.Context, result *workerpb.StatsResult) {
	_ = st.removeStatsResultFiles(ctx, result)
}

func (st *StatsTask) removeStatsResultFiles(ctx context.Context, result *workerpb.StatsResult) error {
	if st.Meta == nil || st.Meta.ChunkManager == nil {
		return nil
	}

	expectedSegmentID := st.GetSegmentID()
	if st.GetTargetSegmentID() != 0 {
		expectedSegmentID = st.GetTargetSegmentID()
	}
	if result.GetCollectionID() != st.GetCollectionID() ||
		result.GetPartitionID() != st.GetPartitionID() ||
		result.GetSegmentID() != expectedSegmentID {
		mlog.Warn(ctx, "refuse to cleanup rejected stats files for a mismatched segment",
			mlog.FieldTaskID(st.GetTaskID()),
			mlog.Int64("resultCollectionID", result.GetCollectionID()),
			mlog.Int64("resultPartitionID", result.GetPartitionID()),
			mlog.Int64("resultSegmentID", result.GetSegmentID()))
		return nil
	}

	basePath, files, err := collectRejectedStatsResultFiles(
		result, st.Meta.ChunkManager.RootPath(),
		st.GetCollectionID(), st.GetPartitionID(), expectedSegmentID)
	if err != nil {
		mlog.Warn(ctx, "failed to collect rejected stats result files",
			mlog.FieldTaskID(st.GetTaskID()),
			mlog.FieldSegmentID(st.GetSegmentID()),
			mlog.Err(err))
		return nil
	}
	if len(files) == 0 {
		return nil
	}
	// Complete keys are absolute filesystem paths locally and bucket-relative
	// object keys remotely. Never resolve a local base against the process CWD
	// or pass a filesystem path to remote storage.
	if _, local := st.Meta.ChunkManager.(*storage.LocalChunkManager); local != path.IsAbs(basePath) {
		mlog.Warn(ctx, "refuse to cleanup rejected stats files with a manifest base for another storage namespace",
			mlog.FieldTaskID(st.GetTaskID()),
			mlog.String("basePath", basePath))
		return nil
	}
	if err := st.Meta.ChunkManager.MultiRemove(ctx, files); err != nil {
		mlog.Warn(ctx, "failed to cleanup rejected stats result files",
			mlog.FieldTaskID(st.GetTaskID()),
			mlog.FieldSegmentID(st.GetSegmentID()),
			mlog.Strings("files", files),
			mlog.Err(err))
		return err
	}
	return nil
}

func collectRejectedStatsResultFiles(
	result *workerpb.StatsResult,
	rootPath string,
	collectionID, partitionID, segmentID int64,
) (string, []string, error) {
	files := make([]string, 0)
	seen := make(map[string]struct{})
	addStatsFiles := func(statsBasePath string, statFiles []string, relative bool) error {
		local := path.IsAbs(statsBasePath)
		statsPrefix := statsBasePath + "/"
		if local {
			statsPrefix = path.Clean(statsBasePath) + "/"
		}
		for _, file := range statFiles {
			if strings.TrimSpace(file) == "" {
				continue
			}
			// JSON reports names relative to the field's stats directory;
			// TEXT reports complete keys. Decode before the shared check.
			if relative {
				if path.IsAbs(file) {
					return merr.WrapErrDataIntegrityMsg("rejected JSON stats file must be relative to its stats directory")
				}
				file = statsBasePath + "/" + file
			}
			checkedFile := file
			if local {
				checkedFile = path.Clean(file)
			}
			// Workers report complete TEXT stats keys, including an absolute
			// filesystem path on local storage. Do not guess a prefix for a
			// relative filename or a key outside this field's stats directory.
			if !strings.HasPrefix(checkedFile, statsPrefix) {
				return merr.WrapErrDataIntegrityMsg("rejected stats file escapes its stats directory")
			}
			// Clean only for the local directory check. Remote object keys must be
			// deleted exactly as reported, not rewritten as filesystem paths.
			if _, ok := seen[file]; ok {
				continue
			}
			seen[file] = struct{}{}
			files = append(files, file)
		}
		return nil
	}
	manifest := result.GetBaseManifest()
	if manifest == "" {
		manifest = result.GetManifest()
	}
	basePath := rootPath
	if manifest != "" {
		var err error
		basePath, _, err = packed.UnmarshalManifestPath(manifest)
		if err != nil {
			return "", nil, err
		}
		if err := validateStatsManifestBase(basePath, collectionID, partitionID, segmentID); err != nil {
			return "", nil, err
		}
		if result.GetManifest() != "" && result.GetManifest() != manifest {
			resultBase, _, err := packed.UnmarshalManifestPath(result.GetManifest())
			if err != nil {
				return "", nil, err
			}
			sameBase := resultBase == basePath
			if path.IsAbs(basePath) {
				sameBase = path.Clean(resultBase) == path.Clean(basePath)
			}
			if !sameBase {
				return "", nil, merr.WrapErrDataIntegrityMsg("rejected stats result changes manifest base path")
			}
		}
	}

	// Manifest-less V2 results use build/version directories; V3 uses _stats.
	validateLegacyLocation := func(fieldID, buildID, version int64) error {
		if buildID <= 0 || version <= 0 {
			return merr.WrapErrDataIntegrityMsg(
				"rejected stats result for field %d carries no build ID or version to locate its stats directory", fieldID)
		}
		return nil
	}
	for fieldID, stats := range result.GetTextStatsLogs() {
		statsBase := basePath + fmt.Sprintf("/_stats/text_index.%d", fieldID)
		if manifest == "" {
			if err := validateLegacyLocation(fieldID, stats.GetBuildID(), stats.GetVersion()); err != nil {
				return "", nil, err
			}
			statsBase = metautil.BuildTextIndexPrefix(rootPath, stats.GetBuildID(), stats.GetVersion(),
				collectionID, partitionID, segmentID, fieldID)
		}
		if err := addStatsFiles(statsBase, stats.GetFiles(), false); err != nil {
			return "", nil, err
		}
	}
	for fieldID, stats := range result.GetJsonKeyStatsLogs() {
		statsBase := metautil.BuildJSONKeyStatsV3Prefix(basePath, fieldID)
		if manifest == "" {
			if err := validateLegacyLocation(fieldID, stats.GetBuildID(), stats.GetVersion()); err != nil {
				return "", nil, err
			}
			statsBase = metautil.BuildJSONKeyStatsPrefix(rootPath,
				stats.GetJsonKeyStatsDataFormat(), stats.GetBuildID(), stats.GetVersion(),
				collectionID, partitionID, segmentID, fieldID)
		}
		if err := addStatsFiles(statsBase, stats.GetFiles(), true); err != nil {
			return "", nil, err
		}
	}
	return basePath, files, nil
}

func validateStatsManifestBase(basePath string, collectionID, partitionID, segmentID int64) error {
	// Manifests carry complete storage keys, not provider URIs.  A URI would
	// be passed verbatim to ChunkManager cleanup and is not a valid object key.
	if strings.Contains(basePath, "://") {
		return merr.WrapErrDataIntegrityMsg("stats manifest base must be a storage key")
	}
	if path.IsAbs(basePath) {
		basePath = path.Clean(basePath)
	}
	if !meta.SegmentBaseMatches(basePath, collectionID, partitionID, segmentID) {
		return merr.WrapErrDataIntegrityMsg("stats manifest base does not match task segment identity")
	}
	return nil
}

func (st *StatsTask) DropTaskOnWorker(cluster session.Cluster) {
	st.tryDropTaskOnWorker(cluster)
}

// Helper for empty segment handling
func (st *StatsTask) handleEmptySegment(ctx context.Context) error {
	result := &workerpb.StatsResult{
		TaskID:       st.GetTaskID(),
		State:        st.GetState(),
		FailReason:   st.GetFailReason(),
		CollectionID: st.GetCollectionID(),
		PartitionID:  st.GetPartitionID(),
		SegmentID:    st.GetSegmentID(),
		Channel:      st.GetInsertChannel(),
		NumRows:      0,
	}

	if err := st.SetJobInfo(ctx, result); err != nil {
		return err
	}

	if err := st.updateStateWithMeta(ctx, indexpb.JobState_JobStateFinished, "segment num row is zero"); err != nil {
		return err
	}

	return nil
}

// Prepare the stats request
func (st *StatsTask) prepareJobRequest(ctx context.Context, segment *meta.SegmentInfo) (*workerpb.CreateStatsRequest, error) {
	collInfo, err := st.handler.GetCollection(ctx, segment.GetCollectionID())
	if err != nil {
		return nil, merr.Wrap(err, "failed to get collection info")
	}
	// GetCollection can return (nil, nil) on a cache miss; merr.Wrap(nil) would
	// be nil and silently submit a malformed request, so guard collInfo
	// separately with a typed not-found.
	if collInfo == nil {
		return nil, merr.WrapErrCollectionNotFound(segment.GetCollectionID())
	}
	if collInfo.Schema == nil || len(collInfo.Schema.GetFields()) == 0 {
		return nil, merr.WrapErrServiceInternalMsg("collection schema is nil or has no fields, collectionID: %d", segment.GetCollectionID())
	}

	// Calculate binlog allocation
	binlogNum := (segment.GetSegmentSize()/Params.DataNodeCfg.BinLogMaxSize.GetAsInt64() + 1) *
		int64(len(collInfo.Schema.GetFields())) *
		paramtable.Get().DataCoordCfg.CompactionPreAllocateIDExpansionFactor.GetAsInt64()

	// Allocate IDs
	start, end, err := st.allocator.AllocN(binlogNum + int64(len(collInfo.Schema.GetFunctions())) + 1)
	if err != nil {
		return nil, merr.Wrap(err, "failed to allocate log IDs")
	}

	_, readBasis := taskresource.StatsInputSizes(segment, collInfo.Schema, st.GetSubJobType())
	req := &workerpb.CreateStatsRequest{
		ClusterID:       Params.CommonCfg.ClusterPrefix.GetValue(),
		TaskID:          st.GetTaskID(),
		CollectionID:    segment.GetCollectionID(),
		PartitionID:     segment.GetPartitionID(),
		InsertChannel:   segment.GetInsertChannel(),
		SegmentID:       segment.GetID(),
		StorageConfig:   meta.CreateStorageConfig(),
		Schema:          collInfo.Schema,
		SubJobType:      st.GetSubJobType(),
		TargetSegmentID: st.GetTargetSegmentID(),
		InsertLogs:      segment.GetBinlogs(),
		ReadBasisBytes:  readBasis,
		StartLogID:      start,
		EndLogID:        end,
		NumRows:         segment.GetNumOfRows(),
		// update version after check
		TaskVersion:                      st.GetVersion(),
		EnableJsonKeyStats:               Params.CommonCfg.EnabledJSONKeyStats.GetAsBool(),
		JsonKeyStatsDataFormat:           common.JSONStatsDataFormatVersion,
		TaskSlot:                         st.taskSlot,
		StorageVersion:                   segment.StorageVersion,
		CurrentScalarIndexVersion:        st.ievm.ResolveScalarIndexVersion(),
		JsonStatsMaxShreddingColumns:     Params.DataCoordCfg.JSONStatsMaxShreddingColumns.GetAsInt64(),
		JsonStatsShreddingRatioThreshold: Params.DataCoordCfg.JSONStatsShreddingRatioThreshold.GetAsFloat(),
		JsonStatsWriteBatchSize:          Params.DataCoordCfg.JSONStatsWriteBatchSize.GetAsInt64(),
		ManifestPath:                     segment.GetManifestPath(),
		EnableManifestDelta:              true,
	}
	if err := meta.WrapPluginContext(segment.GetCollectionID(), collInfo.Schema.GetProperties(), req); err != nil {
		return nil, err
	}

	return req, nil
}

func (st *StatsTask) SetJobInfo(ctx context.Context, result *workerpb.StatsResult) error {
	var err error
	switch st.GetSubJobType() {
	case indexpb.StatsSubJob_TextIndexJob:
		err = st.commitTextIndexStats(ctx, result)
		if err != nil {
			mlog.Warn(ctx, "save text index stats result failed", mlog.FieldTaskID(st.GetTaskID()),
				mlog.FieldSegmentID(st.GetSegmentID()), mlog.Err(err))
			break
		}
	case indexpb.StatsSubJob_JsonKeyIndexJob:
		err = st.commitJSONKeyStats(ctx, result)
		if err != nil {
			mlog.Warn(ctx, "save json key index stats result failed", mlog.Int64("taskId", st.GetTaskID()),
				mlog.FieldSegmentID(st.GetSegmentID()), mlog.Err(err))
			break
		}
	case indexpb.StatsSubJob_Sort:
		// For V2 segments (no manifest), persist statsLogs and bm25Logs.
		// For V3 segments (manifest set), stats are already in manifest.
		segment := st.Meta.GetHealthySegment(ctx, st.GetTargetSegmentID())
		if segment != nil && segment.GetManifestPath() == "" {
			var operators []meta.SegmentOperator
			if len(result.GetStatsLogs()) > 0 {
				operators = append(operators, meta.SetStatslogs(result.GetStatsLogs()))
			}
			if len(result.GetBm25Logs()) > 0 {
				operators = append(operators, meta.SetBm25Statslogs(result.GetBm25Logs()))
			}
			if len(operators) > 0 {
				err = st.Meta.UpdateSegment(st.GetTargetSegmentID(), operators...)
				if err != nil {
					mlog.Warn(ctx, "save sort stats result failed", mlog.FieldTaskID(st.GetTaskID()),
						mlog.FieldSegmentID(st.GetTargetSegmentID()), mlog.Err(err))
					break
				}
			}
		}
	case indexpb.StatsSubJob_BM25Job:
	// bm25 logs are generated during with segment flush.
	default:
		mlog.Warn(ctx, "unexpected sub job type", mlog.String("type", st.GetSubJobType().String()))
	}

	// if segment is not found, it means the segment is already dropped,
	// so we can ignore the error and mark task as finished.
	if err != nil && !errors.Is(err, merr.ErrSegmentNotFound) {
		return err
	}
	// Update segment manifest version so subsequent stats tasks use the latest version.
	if manifest := result.GetManifest(); manifest != "" &&
		st.GetSubJobType() != indexpb.StatsSubJob_TextIndexJob &&
		st.GetSubJobType() != indexpb.StatsSubJob_JsonKeyIndexJob {
		segID := st.GetSegmentID()
		if st.GetSubJobType() == indexpb.StatsSubJob_Sort {
			segID = st.GetTargetSegmentID()
		}
		var updateErr error
		if st.shouldPublishPreparedManifest(ctx, segID, result) {
			var catalogMutation meta.SegmentCatalogMutation
			if st.GetSubJobType() == indexpb.StatsSubJob_Sort {
				// A legacy sort rewrites insert files and filters deletes and TTL.
				catalogMutation.Operators = []meta.UpdateOperator{
					meta.MarkReplacedManifestFormatsUnknown(segID, manifest),
				}
			}
			updateErr = classifyStatsManifestCommitError(st.Meta.CommitSegmentManifest(ctx, meta.SegmentManifestCommit{
				SegmentID:        segID,
				ExpectedManifest: result.GetBaseManifest(),
				Mutation: meta.ManifestMutation{
					Type:         meta.ManifestMutationNoop,
					ManifestPath: manifest,
				},
				CatalogMutation: catalogMutation,
			}))
		} else {
			updateErr = st.Meta.UpdateSegmentsInfo(ctx, meta.UpdateManifest(segID, manifest))
		}
		if updateErr != nil {
			mlog.Warn(ctx, "failed to update manifest after stats task",
				mlog.FieldTaskID(st.GetTaskID()),
				mlog.FieldSegmentID(segID),
				mlog.Err(updateErr))
			if !errors.Is(updateErr, merr.ErrSegmentNotFound) {
				return updateErr
			}
		} else {
			// The SegmentMeta mutation is committed (manifest version
			// advanced); reconcile the DataView snapshot asynchronously so
			// consumers observe the new manifest version.
			st.Meta.RecomputeDataView(ctx, st.GetCollectionID())
		}
	}

	mlog.Info(ctx, "SetJobInfo for stats task success", mlog.FieldTaskID(st.GetTaskID()),
		mlog.Int64("oldSegmentID", st.GetSegmentID()), mlog.Int64("targetSegmentID", st.GetTargetSegmentID()),
		mlog.String("subJobType", st.GetSubJobType().String()), mlog.String("state", st.GetState().String()))
	if st.GetSubJobType() == indexpb.StatsSubJob_Sort && st.Meta.GetHealthySegment(ctx, st.GetTargetSegmentID()) != nil {
		meta.NotifySegmentIndexBuild(st.GetTargetSegmentID())
	}
	return nil
}

// commitTextIndexStats publishes a completed standalone TextIndexJob. For a
// StorageV3 segment DataCoord runs the manifest transaction itself: it rebuilds
// the text-index StatEntries from the worker's raw result and commits them onto
// the segment's *current* manifest via CommitSegmentManifest (a structured
// ManifestMutationCommitUpdates), rebasing rather than adopting a manifest the
// worker pre-baked against a possibly stale base. TextStatsLogs already carries
// full object keys, so the same entries feed both the loon transaction and the
// SegmentInfo dual-write. For a V2 segment (no manifest) it falls back to the
// ordinary operator that persists the stats into SegmentInfo.
func (st *StatsTask) commitTextIndexStats(ctx context.Context, result *workerpb.StatsResult) error {
	segment := st.Meta.GetSegment(ctx, st.GetSegmentID())
	textStats := result.GetTextStatsLogs()
	if !canCommitStatsManifestDelta(segment) {
		if segment != nil && meta.IsSegmentHealthy(segment) &&
			len(textStats) > 0 &&
			result.GetBaseManifest() == "" && result.GetManifest() == "" &&
			statsAlreadyCommitted(segment.GetTextStatsLogs(), textStats, func(s *datapb.TextIndexStats) int64 { return s.GetBuildID() }) {
			mlog.Info(ctx, "text index stats already applied on V2 segment; skipping update",
				mlog.FieldTaskID(st.GetTaskID()), mlog.FieldSegmentID(st.GetSegmentID()))
			return nil
		}
		// V2 segment, or one retired by compaction while the task ran: the operator
		// persists stats when no manifest is present and discards the obsolete
		// result otherwise, so the task still reaches a terminal state.
		return st.Meta.UpdateSegmentsInfo(ctx, updateStatsResultIfManifestMatches(ctx, st.GetSegmentID(), st.GetTaskID(), result))
	}
	if len(textStats) == 0 {
		return nil
	}
	if statsAlreadyCommitted(segment.GetTextStatsLogs(), textStats, func(s *datapb.TextIndexStats) int64 { return s.GetBuildID() }) {
		mlog.Info(ctx, "text index stats already applied; skipping manifest commit",
			mlog.FieldTaskID(st.GetTaskID()), mlog.FieldSegmentID(st.GetSegmentID()))
		return nil
	}
	// No ExpectedManifest CAS: the per-segment commit lock serializes framework
	// writers, so the transaction is generated from whatever pointer is current
	// under that lock, and CommitSegmentManifest itself fails publication as stale
	// if the pointer moves during manifest I/O (an out-of-lock writer). Pinning the
	// pointer read a moment ago would only spuriously discard a result a concurrent
	// sibling sub-job (e.g. the JSON-key commit) merely committed past.
	return classifyStatsManifestCommitError(st.Meta.CommitSegmentManifest(ctx, meta.SegmentManifestCommit{
		SegmentID:     st.GetSegmentID(),
		StorageConfig: meta.CreateStorageConfig(),
		Mutation: meta.ManifestMutation{
			Type: meta.ManifestMutationCommitUpdates,
			Updates: &packed.ManifestUpdates{
				// Pin current_scalar_index_version to the value the worker actually
				// built the index with (echoed per entry), not a fresh resolve which
				// could drift from the shipped index.
				Stats: packed.TextIndexStatEntries(textStats, pinnedScalarIndexVersion(textStats)),
			},
		},
		CatalogMutation: meta.SegmentCatalogMutation{TextStats: textStats},
	}))
}

// commitJSONKeyStats is the JsonKeyIndexJob analog of commitTextIndexStats.
// The manifest requires absolute stat-file paths, while the result ships
// manifest-relative paths (kept relative for the SegmentInfo dual-write and read
// reconstruction), so it rebuilds the absolute form against the segment's stable
// base path — exactly the conversion the worker applied before it stopped baking.
func (st *StatsTask) commitJSONKeyStats(ctx context.Context, result *workerpb.StatsResult) error {
	segment := st.Meta.GetSegment(ctx, st.GetSegmentID())
	jsonStats := result.GetJsonKeyStatsLogs()
	if !canCommitStatsManifestDelta(segment) {
		if segment != nil && meta.IsSegmentHealthy(segment) &&
			len(jsonStats) > 0 &&
			result.GetBaseManifest() == "" && result.GetManifest() == "" &&
			statsAlreadyCommitted(segment.GetJsonKeyStats(), jsonStats, func(s *datapb.JsonKeyStats) int64 { return s.GetBuildID() }) {
			mlog.Info(ctx, "json key stats already applied on V2 segment; skipping update",
				mlog.FieldTaskID(st.GetTaskID()), mlog.FieldSegmentID(st.GetSegmentID()))
			return nil
		}
		return st.Meta.UpdateSegmentsInfo(ctx, updateStatsResultIfManifestMatches(ctx, st.GetSegmentID(), st.GetTaskID(), result))
	}
	if len(jsonStats) == 0 {
		return nil
	}
	if statsAlreadyCommitted(segment.GetJsonKeyStats(), jsonStats, func(s *datapb.JsonKeyStats) int64 { return s.GetBuildID() }) {
		mlog.Info(ctx, "json key stats already applied; skipping manifest commit",
			mlog.FieldTaskID(st.GetTaskID()), mlog.FieldSegmentID(st.GetSegmentID()))
		return nil
	}
	entries, err := jsonKeyStatEntriesForManifest(segment.GetManifestPath(), jsonStats)
	if err != nil {
		return err
	}
	// No ExpectedManifest CAS: the per-segment commit lock serializes framework
	// writers, so the transaction is generated from whatever pointer is current
	// under that lock, and CommitSegmentManifest itself fails publication as stale
	// if the pointer moves during manifest I/O (an out-of-lock writer). Pinning the
	// pointer read a moment ago would only spuriously discard a result a concurrent
	// sibling sub-job (e.g. the text-index commit) merely committed past.
	return classifyStatsManifestCommitError(st.Meta.CommitSegmentManifest(ctx, meta.SegmentManifestCommit{
		SegmentID:     st.GetSegmentID(),
		StorageConfig: meta.CreateStorageConfig(),
		Mutation: meta.ManifestMutation{
			Type: meta.ManifestMutationCommitUpdates,
			Updates: &packed.ManifestUpdates{
				Stats: entries,
			},
		},
		CatalogMutation: meta.SegmentCatalogMutation{JSONKeyStats: jsonStats},
	}))
}

// canCommitStatsManifestDelta reports whether the DataCoord-run manifest
// transaction applies: a live StorageV3 segment with a published manifest. A
// nil/unhealthy segment or a V2 segment routes to the non-manifest fallback.
func canCommitStatsManifestDelta(segment *meta.SegmentInfo) bool {
	return segment != nil &&
		meta.IsSegmentHealthy(segment) &&
		segment.GetStorageVersion() == storage.StorageV3 &&
		segment.GetManifestPath() != ""
}

// statsAlreadyCommitted is a restart-safe idempotent-replay guard. Every field's
// BuildID equals its stats task's globally unique task ID, and CommitSegmentManifest
// dual-writes the stats into SegmentInfo atomically with the manifest pointer, so a
// persisted BuildID that matches this result is an exactly-once token: the commit
// already landed (even across a DataCoord restart, since TextStatsLogs/JsonKeyStats
// are persisted to etcd and reloaded, unlike a V3 segment's manifest-only binlogs).
// A different or absent BuildID means this is a fresh build to publish. Stats commits
// overwrite by key and are therefore idempotent regardless, so this guard only avoids
// minting a redundant manifest revision on a retry, never a correctness hazard.
func statsAlreadyCommitted[T any](existing, incoming map[int64]T, buildID func(T) int64) bool {
	for fieldID, in := range incoming {
		cur, ok := existing[fieldID]
		if !ok || buildID(cur) != buildID(in) {
			return false
		}
	}
	return true
}

// pinnedScalarIndexVersion returns the current_scalar_index_version the worker
// built the text index with, echoed identically on every entry.
func pinnedScalarIndexVersion(textStats map[int64]*datapb.TextIndexStats) int32 {
	for _, ts := range textStats {
		return ts.GetCurrentScalarIndexVersion()
	}
	return 0
}

// jsonKeyStatEntriesForManifest rebuilds JSON key StatEntries with absolute file
// paths for the manifest transaction. The segment base path is version-independent,
// so reconstructing against the current manifest yields the same physical location
// the worker uploaded to. It clones so the caller's manifest-relative result (reused
// for the SegmentInfo dual-write) is left untouched.
func jsonKeyStatEntriesForManifest(manifestPath string, jsonStats map[int64]*datapb.JsonKeyStats) ([]packed.StatEntry, error) {
	basePath, _, err := packed.UnmarshalManifestPath(manifestPath)
	if err != nil {
		return nil, merr.Wrap(err, "parse manifest path for json stats base path")
	}
	manifestStats := make(map[int64]*datapb.JsonKeyStats, len(jsonStats))
	for fieldID, stats := range jsonStats {
		cloned := proto.Clone(stats).(*datapb.JsonKeyStats)
		prefix := fmt.Sprintf("%s/_stats/json_stats.%d", basePath, fieldID)
		for i, f := range cloned.GetFiles() {
			cloned.Files[i] = prefix + "/" + f
		}
		manifestStats[fieldID] = cloned
	}
	return packed.JSONKeyStatEntries(manifestStats), nil
}

// classifyStatsManifestCommitError preserves the typed manifest conflict while
// marking it with the stats scheduler's stale-result identity. QueryTaskOnWorker
// consumes that identity and discards the obsolete worker result instead of
// retrying it as a generic service-unavailable failure.
func classifyStatsManifestCommitError(err error) error {
	if errors.Is(err, meta.ErrSegmentManifestStale) {
		return staleStatsResultError{cause: err}
	}
	return err
}

// staleStatsResultError tags a segment-manifest conflict as a stale stats
// result while preserving the wrapped chain (ServiceUnavailable +
// errSegmentManifestStale via Unwrap). It implements Is so both stdlib
// errors.Is (used by testify's ErrorIs) and cockroachdb errors.Is detect
// errStatsResultStale; cockroachdb v1.9.1's errors.Mark yields a marker with no
// Is method, invisible to stdlib errors.Is.
type staleStatsResultError struct{ cause error }

func (e staleStatsResultError) Error() string        { return e.cause.Error() }
func (e staleStatsResultError) Unwrap() error        { return e.cause }
func (e staleStatsResultError) Is(target error) bool { return target == errStatsResultStale }

// shouldPublishPreparedManifest identifies the temporary compatibility path
// for workers which still return a prepared stats manifest, including the
// first manifest. The Noop adapter keeps pointer publication serialized while
// a follow-up changes workers to return structured deltas.
func (st *StatsTask) shouldPublishPreparedManifest(ctx context.Context, segmentID int64, result *workerpb.StatsResult) bool {
	segment := st.Meta.GetSegment(ctx, segmentID)
	return segment != nil &&
		// Skip a segment retired by compaction while the stats task was still
		// running: GetSegment returns dropped segments, and routing one into
		// CommitSegmentManifest would only fail its health check. The ordinary
		// fallback path (updateStatsResultIfManifestMatches) discards the
		// obsolete result instead, so the task reaches a terminal state.
		meta.IsSegmentHealthy(segment) &&
		segment.GetStorageVersion() == storage.StorageV3 &&
		result.GetManifest() != "" &&
		// Nothing to publish when the worker's manifest already matches the
		// current pointer; fall through to the ordinary no-op path instead of
		// re-publishing an identical revision.
		!packed.SameManifestPath(result.GetManifest(), segment.GetManifestPath())
}

func updateStatsResultIfManifestMatches(ctx context.Context, segmentID, taskID int64, result *workerpb.StatsResult) meta.UpdateOperator {
	return func(modPack *meta.UpdateSegmentPack) bool {
		current := modPack.Peek(segmentID)
		if current == nil || !meta.IsSegmentHealthy(current) {
			mlog.Warn(ctx, "discard stats result for missing or unhealthy segment",
				mlog.FieldTaskID(taskID),
				mlog.FieldSegmentID(segmentID),
				mlog.Bool("segmentMissing", current == nil))
			return modPack.Fail(errStatsResultDiscarded)
		}
		if result.GetBaseManifest() != "" && !packed.SameManifestPath(current.GetManifestPath(), result.GetBaseManifest()) {
			mlog.Info(ctx, "discard stale stats result",
				mlog.FieldTaskID(taskID),
				mlog.FieldSegmentID(segmentID),
				mlog.String("baseManifest", result.GetBaseManifest()),
				mlog.String("currentManifest", current.GetManifestPath()),
				mlog.String("resultManifest", result.GetManifest()))
			return modPack.Fail(errStatsResultStale)
		}

		hasTextStats := len(result.GetTextStatsLogs()) > 0
		hasJSONStats := len(result.GetJsonKeyStatsLogs()) > 0
		manifestChanged := result.GetManifest() != "" && !packed.SameManifestPath(current.GetManifestPath(), result.GetManifest())
		if !hasTextStats && !hasJSONStats && !manifestChanged {
			return false
		}
		if manifestChanged && current.GetStorageVersion() == storage.StorageV3 {
			return modPack.Fail(merr.WrapErrServiceInternalMsg(
				"StorageV3 stats manifest publication must use CommitSegmentManifest, segmentID=%d", segmentID))
		}

		segment := modPack.Get(segmentID)
		if segment == nil {
			return modPack.Fail(errStatsResultDiscarded)
		}

		if hasTextStats {
			if segment.TextStatsLogs == nil {
				segment.TextStatsLogs = make(map[int64]*datapb.TextIndexStats)
			}
			for fieldID, logs := range result.GetTextStatsLogs() {
				segment.TextStatsLogs[fieldID] = logs
			}
		}

		if hasJSONStats {
			if segment.JsonKeyStats == nil {
				segment.JsonKeyStats = make(map[int64]*datapb.JsonKeyStats)
			}
			for fieldID, logs := range result.GetJsonKeyStatsLogs() {
				segment.JsonKeyStats[fieldID] = logs
			}
		}
		if result.GetManifest() != "" && !packed.SameManifestPath(segment.GetManifestPath(), result.GetManifest()) {
			segment.ManifestPath = result.GetManifest()
		}
		return true
	}
}
