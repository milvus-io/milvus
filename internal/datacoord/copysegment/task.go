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

package copysegment

import (
	"context"
	"fmt"
	"net/url"
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/datacoord/taskresource"
	"github.com/milvus-io/milvus/internal/metastore/model"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// CopySegmentTaskFilter defines a predicate function for filtering copy segment tasks.
type CopySegmentTaskFilter func(task CopySegmentTask) bool

// WithCopyTaskJob creates a filter that matches tasks belonging to a specific job.
//
// Use case: Retrieving all tasks for a job to check progress or handle failures
func WithCopyTaskJob(jobID int64) CopySegmentTaskFilter {
	return func(task CopySegmentTask) bool {
		return task.GetJobId() == jobID
	}
}

// WithCopyTaskStates creates a filter that matches tasks in any of the provided states.
//
// Use case: Finding all pending tasks for scheduling, or failed tasks for cleanup
func WithCopyTaskStates(states ...datapb.CopySegmentTaskState) CopySegmentTaskFilter {
	return func(task CopySegmentTask) bool {
		for _, state := range states {
			if task.GetState() == state {
				return true
			}
		}
		return false
	}
}

// UpdateCopySegmentTaskAction defines a functional update operation on a task.
type UpdateCopySegmentTaskAction func(task CopySegmentTask)

// UpdateCopyTaskState creates an action that updates the task state.
//
// State transitions:
//   - Pending → InProgress (when dispatched to DataNode)
//   - InProgress → Completed/Failed (when DataNode reports result)
func UpdateCopyTaskState(state datapb.CopySegmentTaskState) UpdateCopySegmentTaskAction {
	return func(t CopySegmentTask) {
		t.(*Task).Task.Load().State = state
	}
}

// UpdateCopyTaskReason creates an action that updates the task failure reason.
//
// Use case: Recording error message when task fails
func UpdateCopyTaskReason(reason string) UpdateCopySegmentTaskAction {
	return func(t CopySegmentTask) {
		t.(*Task).Task.Load().Reason = reason
	}
}

// UpdateCopyTaskNodeID creates an action that updates the assigned DataNode ID.
//
// Use case: Recording which DataNode is executing the task
func UpdateCopyTaskNodeID(nodeID int64) UpdateCopySegmentTaskAction {
	return func(t CopySegmentTask) {
		t.(*Task).Task.Load().NodeId = nodeID
	}
}

// UpdateCopyTaskCompleteTs creates an action that updates the task completion timestamp.
//
// Use case: Recording when the task finished for metrics and debugging
func UpdateCopyTaskCompleteTs(completeTs uint64) UpdateCopySegmentTaskAction {
	return func(t CopySegmentTask) {
		t.(*Task).Task.Load().CompleteTs = completeTs
	}
}

// CopySegmentTask defines the interface for copy segment task operations.
//
// Extends task.Task interface with copy-segment-specific methods.
type CopySegmentTask interface {
	task.Task
	GetTaskId() int64
	GetJobId() int64
	GetCollectionId() int64
	GetNodeId() int64
	GetState() datapb.CopySegmentTaskState
	GetReason() string
	GetIdMappings() []*datapb.CopySegmentIDMapping // Lightweight ID mappings
	GetTR() *timerecord.TimeRecorder
	Clone() CopySegmentTask
}

// copySegmentTask implements CopySegmentTask with atomic state updates.
type Task struct {
	Task atomic.Pointer[datapb.CopySegmentTask] // Atomic pointer for concurrent access

	Ctx          context.Context
	CopyMeta     CopySegmentMeta          // For accessing job metadata and updating task state
	Meta         *meta.Meta               // For accessing segment metadata and collection schema
	IndexMeta    *index.IndexMeta         // For accessing index definitions and segment indexes
	SnapshotMeta SnapshotSource           // For accessing snapshot data (source binlogs)
	Alloc        allocator.Allocator      // For allocating new build IDs to avoid buildID reuse
	Tr           *timerecord.TimeRecorder // For measuring task duration (pending, executing, total)
	Times        *taskcommon.Times        // For tracking task lifecycle timestamps
}

type CopySegmentSnapshotCache struct {
	mu   sync.Mutex
	data *snapshotstorage.SnapshotData
}

func (c *CopySegmentSnapshotCache) load(
	loader func() (*snapshotstorage.SnapshotData, error),
) (*snapshotstorage.SnapshotData, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.data != nil {
		return c.data, nil
	}
	data, err := loader()
	if err != nil {
		return nil, err
	}
	c.data = data
	return data, nil
}

// GetTaskId returns the unique task identifier.
func (t *Task) GetTaskId() int64 {
	return t.Task.Load().GetTaskId()
}

// GetJobId returns the parent job identifier.
func (t *Task) GetJobId() int64 {
	return t.Task.Load().GetJobId()
}

// GetCollectionId returns the target collection identifier.
func (t *Task) GetCollectionId() int64 {
	return t.Task.Load().GetCollectionId()
}

// GetNodeId returns the assigned DataNode identifier (0 if not yet assigned).
func (t *Task) GetNodeId() int64 {
	return t.Task.Load().GetNodeId()
}

// GetState returns the current task state.
func (t *Task) GetState() datapb.CopySegmentTaskState {
	return t.Task.Load().GetState()
}

// GetReason returns the failure reason (empty if task succeeded).
func (t *Task) GetReason() string {
	return t.Task.Load().GetReason()
}

// GetIdMappings returns the source-to-target segment ID mappings.
//
// Each mapping contains:
//   - SourceSegmentId: Segment ID in snapshot
//   - TargetSegmentId: Newly allocated segment ID in target collection
//   - PartitionId: Target partition ID
func (t *Task) GetIdMappings() []*datapb.CopySegmentIDMapping {
	return t.Task.Load().GetIdMappings()
}

// GetTR returns the time recorder for measuring task duration.
func (t *Task) GetTR() *timerecord.TimeRecorder {
	return t.Tr
}

// Clone creates a deep copy of the task for safe concurrent modification.
//
// Why needed:
// - UpdateTask clones before applying actions to avoid race conditions
// - Original task remains accessible to other goroutines during update
//
// The protobuf payload must be deep-copied (proto.Clone): update actions
// mutate the proto in place, so sharing the pointer would leak mutations
// into the cached task before the catalog save succeeds — a failed save
// would leave memory and etcd out of sync.
func (t *Task) Clone() CopySegmentTask {
	cloned := &Task{
		Ctx:          t.Ctx,
		CopyMeta:     t.CopyMeta,
		Meta:         t.Meta,
		IndexMeta:    t.IndexMeta,
		SnapshotMeta: t.SnapshotMeta,
		Alloc:        t.Alloc,
		Tr:           t.Tr,
		Times:        t.Times,
	}
	cloned.Task.Store(proto.Clone(t.Task.Load()).(*datapb.CopySegmentTask))
	return cloned
}

// GetTaskID implements task.Task interface.
func (t *Task) GetTaskID() int64 {
	return t.GetTaskId()
}

// GetTaskType returns the task type for scheduler categorization.
func (t *Task) GetTaskType() taskcommon.Type {
	return taskcommon.CopySegment
}

// GetTaskState returns the generic task state for scheduler.
func (t *Task) GetTaskState() taskcommon.State {
	return taskcommon.FromCopySegmentState(t.GetState())
}

// GetTaskResource: copy tasks stream objects and hold little of them.
func (t *Task) GetTaskResource() taskcommon.Resource {
	return taskresource.CopySegment()
}

// GetTaskSlot returns the number of task slots this task consumes.
//
// Used for resource quota enforcement across different task types.
func (t *Task) GetTaskSlot() int64 {
	return t.Task.Load().GetTaskSlot()
}

// SetTaskTime records a task lifecycle timestamp.
func (t *Task) SetTaskTime(timeType taskcommon.TimeType, time time.Time) {
	t.Times.SetTaskTime(timeType, time)
}

// GetTaskTime retrieves a task lifecycle timestamp.
func (t *Task) GetTaskTime(timeType taskcommon.TimeType) time.Time {
	return timeType.GetTaskTime(t.Times)
}

// GetTaskVersion returns the task version for optimistic concurrency control.
func (t *Task) GetTaskVersion() int64 {
	return t.Task.Load().GetTaskVersion()
}

// CreateTaskOnWorker dispatches the task to a DataNode for execution.
//
// Process flow:
//  1. Retrieve parent job metadata
//  2. Read snapshot data from S3 to get source segment binlogs
//  3. Build source-target segment mappings from task's ID mappings
//  4. Assemble CopySegmentRequest with full binlog information
//  5. Send request to DataNode via cluster.CreateCopySegment
//  6. Update task state to InProgress with assigned node ID
//  7. Record pending duration metric
//
// Parameters:
//   - nodeID: ID of DataNode selected by scheduler
//   - cluster: Cluster session manager for RPC communication
//
// Error handling:
//   - Permanent snapshot assembly errors mark the task and job failed
//   - An external task rejected as unsupported marks the task and job failed
//   - Other transient assembly or DataNode RPC errors leave the task Pending
//     so the scheduler can retry it on a later cycle
//
// Why load the snapshot during dispatch:
// - Snapshot data contains full binlog paths needed for copy
// - The first task for a job reads it from storage to populate CopySegmentRequest
// - Tasks in the same job share a cache to avoid redundant remote reads
func (t *Task) CreateTaskOnWorker(nodeID int64, cluster session.Cluster, resource taskcommon.Resource) {
	ctx := t.Ctx
	mlog.Info(ctx, "processing pending copy segment task...", WrapCopySegmentTaskLog(t)...)
	job := t.CopyMeta.GetJob(ctx, t.GetJobId())
	req, err := AssembleCopySegmentRequest(t, job)
	if err != nil {
		permanent := IsPermanentSnapshotError(err)
		if job != nil && job.GetExternal() {
			err = snapshotstorage.RedactExternalError(err, job.GetExternalSpec())
		}
		mlog.Warn(ctx, "failed to assemble copy segment request",
			WrapCopySegmentTaskLog(t, mlog.FieldNodeID(nodeID), mlog.Err(err))...)
		if permanent {
			t.markTaskAndJobFailed(datapb.CopySegmentTaskState_CopySegmentTaskPending,
				merr.Wrap(err, "failed to assemble copy segment request").Error())
		}
		return
	}
	err = cluster.CreateCopySegment(nodeID, req, t.GetCollectionId(), job.GetExternal(), resource)
	if err != nil {
		mlog.Warn(ctx, "failed to create copy segment task on datanode",
			WrapCopySegmentTaskLog(t, mlog.FieldNodeID(nodeID), mlog.Err(err))...)
		if job.GetExternal() && errors.Is(err, merr.ErrServiceUnimplemented) {
			t.markTaskAndJobFailed(datapb.CopySegmentTaskState_CopySegmentTaskPending,
				merr.Wrap(err, "datanode does not support external copy segment tasks").Error())
		}
		return
	}
	mlog.Info(ctx, "create copy segment task on datanode done",
		WrapCopySegmentTaskLog(t, mlog.FieldNodeID(nodeID))...)
	err = t.CopyMeta.UpdateTask(ctx, t.GetTaskId(),
		UpdateCopyTaskNodeID(nodeID),
		UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskInProgress))
	if err != nil {
		mlog.Warn(ctx, "failed to update copy segment task state",
			WrapCopySegmentTaskLog(t, mlog.FieldNodeID(nodeID), mlog.Err(err))...)
		return
	}
	// Record pending duration
	pendingDuration := t.GetTR().RecordSpan()
	metrics.CopySegmentTaskLatency.WithLabelValues(metrics.Pending).Observe(float64(pendingDuration.Milliseconds()))
	mlog.Info(ctx, "copy segment task start to execute",
		WrapCopySegmentTaskLog(t, mlog.Int64("scheduledNodeID", nodeID),
			mlog.Duration("taskTimeCost/pending", pendingDuration))...)
}

// markTaskAndJobFailed marks both task and job as failed with the given reason
// only while the task is still in expectedState and its job is still active.
func (t *Task) markTaskAndJobFailed(expectedState datapb.CopySegmentTaskState, reason string) {
	ctx := t.Ctx
	if ctx == nil {
		ctx = context.TODO()
	}
	applied, updateErr := t.CopyMeta.UpdateTaskInStateIfJobActive(ctx, t.GetTaskId(),
		expectedState,
		UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskFailed),
		UpdateCopyTaskReason(reason))
	if updateErr != nil {
		mlog.Warn(ctx, "failed to update copy segment task state to failed",
			WrapCopySegmentTaskLog(t, mlog.Err(updateErr))...)
		return
	}
	if !applied {
		mlog.Info(ctx, "skip failing non-active copy segment task",
			WrapCopySegmentTaskLog(t, mlog.String("reason", reason))...)
		return
	}

	// Sync job state immediately (fail-fast)
	job := t.CopyMeta.GetJob(ctx, t.GetJobId())
	if job != nil && !isTerminalCopyJobState(job.GetState()) {
		updateErr = t.CopyMeta.UpdateJobStateAndReleaseRef(ctx, t.GetJobId(),
			UpdateCopyJobState(datapb.CopySegmentJobState_CopySegmentJobFailed),
			UpdateCopyJobReason(reason))
		if updateErr != nil {
			mlog.Warn(ctx, "failed to update job state to Failed",
				mlog.FieldJobID(t.GetJobId()), mlog.Err(updateErr))
		}
	}
	mlog.Warn(ctx, "copy segment task failed",
		WrapCopySegmentTaskLog(t, mlog.String("reason", reason))...)
}

// isCopyTaskLostOnWorker reports whether a QueryCopySegment error means the
// worker-side task is confirmed lost, as opposed to a transient transport error.
//
// Confirmed-loss signals (audited against every construction site on the
// QueryCopySegment path):
//   - merr.ErrNodeNotFound: the node manager no longer knows the assigned
//     DataNode (its session was removed after a restart/replacement), so its
//     in-memory task manager — and the task with it — is gone.
//   - merr.ErrImportSysFailed: on this RPC the code is produced only by the
//     DataNode's task-not-found branch (importv2.WrapTaskNotFoundError when the
//     queried task is absent from its task manager), i.e. the DataNode is alive
//     but restarted and lost the task.
//
// Everything else (gRPC transport errors, node briefly not serving/not ready,
// response decode failures) may coexist with a still-running worker task and
// must be retried by polling, not by re-dispatching.
func isCopyTaskLostOnWorker(err error) bool {
	return errors.Is(err, merr.ErrNodeNotFound) || errors.Is(err, merr.ErrImportSysFailed)
}

// QueryTaskOnWorker polls the DataNode for task execution status.
//
// Process flow:
//  1. Send QueryCopySegmentRequest to assigned DataNode
//  2. Check response state:
//     - In progress or other non-terminal states: keep polling later
//     - Failed: Mark task/job as failed (fail-fast)
//     - Completed: Sync binlog and index metadata to segment
//  3. Update task state accordingly
//
// Failure handling:
//   - A query RPC error is either a transient transport failure or a confirmed loss of the
//     worker-side task; the two must be handled differently (see isCopyTaskLostOnWorker):
//     confirmed loss resets the task to Pending for re-dispatch, transient errors keep the
//     task InProgress so the next check round simply queries again
//   - Re-dispatch is the only way a node restart gets retried: the scheduler only
//     re-dispatches Pending(Init) tasks, never ones left InProgress
//   - Worker failure responses trigger immediate failure
//   - Task failure immediately marks parent job as failed (fail-fast)
//   - Enables quick feedback to user without waiting for timeout
//
// Success handling:
// - Calls SyncCopySegmentTask to update segment metadata
// - Updates binlogs, indexes (vector/scalar/text/JSON)
// - Marks segments as Flushed for query availability
// - Records executing and total duration metrics
//
// Why fail-fast design:
// - User should know immediately if restore is failing
// - No point continuing if one task fails (data integrity)
// - Saves resources by stopping early
func (t *Task) QueryTaskOnWorker(cluster session.Cluster) {
	nodeID := t.GetNodeId()
	req := &datapb.QueryCopySegmentRequest{
		TaskID: t.GetTaskId(),
	}
	resp, err := cluster.QueryCopySegment(nodeID, req)
	// Handle RPC error separately to avoid nil resp dereference.
	if err != nil {
		if !isCopyTaskLostOnWorker(err) {
			// Transient transport failure (network blip, RPC timeout, node briefly
			// not ready). The worker-side task may well still be running, so keep
			// the task InProgress and let the next check round query again.
			// Resetting here would re-dispatch a task that is possibly still
			// executing on a live node, starting a concurrent duplicate copy.
			mlog.Warn(context.TODO(), "transient error querying copy segment task on datanode, will retry",
				WrapCopySegmentTaskLog(t, mlog.FieldNodeID(nodeID), mlog.Err(err))...)
			return
		}
		// Confirmed loss: the worker-side task no longer exists (DataNode
		// restarted/replaced, or its in-memory task manager lost the task).
		// Leaving the task InProgress would make the scheduler poll a dead
		// node until the job-level timeout, since only Pending tasks are
		// re-dispatched. Reset to Pending with NullNodeID so the scheduler
		// re-dispatches it to a live node.
		// Re-dispatch is idempotent: target binlog paths are deterministic
		// transforms of the source paths (same content on overwrite), and each
		// dispatch allocates fresh buildIDs, so index files from a partial
		// earlier attempt are never referenced by meta and are removed by GC.
		//
		// The reset is state-guarded (task still InProgress, parent job still
		// active): this response can arrive long after the query was issued, and
		// in the meantime another task may have failed the parent job. Reviving
		// the task to Pending then would let the scheduler issue one more
		// dispatch for an already-dead job before checkFailedJob converges it
		// back to Failed.
		applied, resetErr := t.CopyMeta.UpdateTaskInStateIfJobActive(context.TODO(), t.GetTaskId(),
			datapb.CopySegmentTaskState_CopySegmentTaskInProgress,
			UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskPending),
			UpdateCopyTaskNodeID(meta.NullNodeID))
		if resetErr != nil {
			mlog.Warn(context.TODO(), "failed to reset copy segment task to pending after worker loss",
				WrapCopySegmentTaskLog(t, mlog.FieldNodeID(nodeID), mlog.Err(resetErr))...)
			return
		}
		if !applied {
			mlog.Info(context.TODO(), "skip resetting copy segment task after worker loss: task left InProgress or job no longer active",
				WrapCopySegmentTaskLog(t, mlog.FieldNodeID(nodeID), mlog.Err(err))...)
			return
		}
		mlog.Info(context.TODO(), "reset copy segment task to pending due to worker loss, will re-dispatch",
			WrapCopySegmentTaskLog(t, mlog.FieldNodeID(nodeID), mlog.Err(err))...)
		return
	}

	// Handle task execution failure (resp is guaranteed non-nil here)
	if resp.GetState() == datapb.CopySegmentTaskState_CopySegmentTaskFailed {
		reason := resp.GetReason()
		if job := t.CopyMeta.GetJob(t.Ctx, t.GetJobId()); job != nil && job.GetExternal() {
			reason = snapshotstorage.RedactExternalErrorText(reason, job.GetExternalSpec())
		}
		t.markTaskAndJobFailed(datapb.CopySegmentTaskState_CopySegmentTaskInProgress, reason)
		return
	}

	if resp.GetState() != datapb.CopySegmentTaskState_CopySegmentTaskCompleted {
		return
	}

	// Startup's asynchronous schema reload can exhaust its retries. Resolve a
	// cold candidate's collection here; a failed lookup leaves the completed
	// worker result and task state intact so the next poll can retry it.
	if t.Meta != nil && t.IndexMeta != nil && !t.IndexMeta.JSONFlatSchemaReady(t.GetCollectionId()) {
		ctx := t.Ctx
		if ctx == nil {
			ctx = context.TODO()
		}
		if err := t.Meta.ReloadCollectionFromRootcoord(ctx, t.Meta.Broker, t.GetCollectionId()); err != nil {
			mlog.Warn(ctx, "failed to resolve collection schema before syncing copied indexes, will retry", WrapCopySegmentTaskLog(t, mlog.Err(err))...)
			return
		}
		if !t.IndexMeta.JSONFlatSchemaReady(t.GetCollectionId()) {
			mlog.Info(ctx, "collection schema is not ready for copied indexes, will retry", WrapCopySegmentTaskLog(t)...)
			return
		}
	}

	// Sync task state and binlog info
	err = SyncCopySegmentTask(t, resp, t.CopyMeta, t.Meta, t.IndexMeta)
	if err != nil {
		t.markTaskAndJobFailed(datapb.CopySegmentTaskState_CopySegmentTaskInProgress,
			fmt.Sprintf("failed to sync segment metadata: %v", err))
		return
	}

	mlog.Info(context.TODO(), "query copy segment task",
		WrapCopySegmentTaskLog(t, mlog.String("respState", resp.GetState().String()),
			mlog.String("reason", resp.GetReason()))...)
}

// DropTaskOnWorker removes task resources from the DataNode.
//
// Process flow:
//  1. Send DropCopySegment RPC to assigned DataNode
//  2. DataNode cleans up task state and temporary files
//  3. Clear the node ID of the task, so that GC does not have to drop it again
//
// When called:
// - After task completes successfully (cleanup)
// - After task fails and is marked for deletion (cleanup)
//
// Error handling:
// - A node that no longer exists has nothing left to drop, so this counts as success
// - Other errors are logged and keep the node ID; GC drops the task again
func (t *Task) DropTaskOnWorker(cluster session.Cluster) {
	nodeID := t.GetNodeId()
	if nodeID == meta.NullNodeID {
		return
	}
	err := cluster.DropCopySegment(nodeID, t.GetTaskId())
	if err != nil && !errors.Is(err, merr.ErrNodeNotFound) {
		mlog.Warn(context.TODO(), "failed to drop copy segment task on datanode",
			WrapCopySegmentTaskLog(t, mlog.FieldNodeID(nodeID), mlog.Err(err))...)
		return
	}
	if err := t.CopyMeta.UpdateTask(t.Ctx, t.GetTaskId(), UpdateCopyTaskNodeID(meta.NullNodeID)); err != nil {
		mlog.Warn(t.Ctx, "failed to clear the node of a dropped copy segment task",
			WrapCopySegmentTaskLog(t, mlog.FieldNodeID(nodeID), mlog.Err(err))...)
		return
	}
	mlog.Info(context.TODO(), "drop copy segment task on datanode done",
		WrapCopySegmentTaskLog(t, mlog.FieldNodeID(nodeID))...)
}

// WrapCopySegmentTaskLog creates structured log fields for copy segment tasks.
//
// Standard fields included:
//   - taskID: Unique task identifier
//   - jobID: Parent job identifier
//   - collectionID: Target collection
//   - state: Current task state
//
// Use case: Consistent logging format across all task operations
func WrapCopySegmentTaskLog(task CopySegmentTask, fields ...mlog.Field) []mlog.Field {
	res := []mlog.Field{
		mlog.FieldTaskID(task.GetTaskId()),
		mlog.FieldJobID(task.GetJobId()),
		mlog.FieldCollectionID(task.GetCollectionId()),
		mlog.String("state", task.GetState().String()),
	}
	res = append(res, fields...)
	return res
}

// AssembleCopySegmentRequest builds the request for DataNode copy segment operation.
//
// Process flow:
//  1. Read complete snapshot data from S3 (contains source segment descriptions)
//  2. Build source segment lookup map for efficient retrieval
//  3. For each ID mapping in the task:
//     a. Lookup source segment in snapshot data
//     b. Build CopySegmentSource with full binlog paths (insert/stats/delta/index)
//     c. Build CopySegmentTarget with only IDs (binlogs generated during copy)
//  4. Assemble CopySegmentRequest with sources, targets, and storage config
//
// Parameters:
//   - task: Copy segment task containing ID mappings
//   - job: Parent job containing snapshot name and options
//
// Returns:
//   - CopySegmentRequest ready to send to DataNode
//   - Error if snapshot data cannot be read
//
// Why read full snapshot:
// - Source segments contain complete binlog paths for all file types
// - Index files (vector/scalar/text/JSON) need to be copied with segment data
// - Snapshot is authoritative source for segment metadata
//
// Source vs Target:
// - Source: Full binlog paths from snapshot (what to copy)
// - Target: Only IDs (where to copy, paths generated on DataNode)
func AssembleCopySegmentRequest(task CopySegmentTask, job CopySegmentJob) (*datapb.CopySegmentRequest, error) {
	t := task.(*Task)
	ctx := t.Ctx
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	if job == nil {
		return nil, merr.WrapErrServiceInternalMsg(
			"copy segment job %d not found while assembling task %d",
			t.GetJobId(),
			t.GetTaskId(),
		)
	}

	// Read complete snapshot data from S3 to retrieve source segment binlogs
	var (
		snapshotData *snapshotstorage.SnapshotData
		err          error
	)
	concreteJob, ok := job.(*Job)
	if !ok || concreteJob.SnapshotCache == nil {
		return nil, merr.WrapErrServiceInternalMsg(
			"copy segment job %d has no snapshot cache",
			job.GetJobId(),
		)
	}
	snapshotData, err = concreteJob.SnapshotCache.load(func() (*snapshotstorage.SnapshotData, error) {
		var loaded *snapshotstorage.SnapshotData
		if job.GetExternal() {
			resolved, resolveErr := snapshotstorage.ResolveForeignStorage(
				ctx,
				snapshotstorage.InstanceConfigFromParamtable(Params),
				snapshotstorage.DirectionRestore,
				job.GetSnapshotS3Location(),
				job.GetExternalSpec(),
			)
			if resolveErr != nil {
				return nil, resolveErr
			}
			loaded, err = t.SnapshotMeta.ReadExternalSnapshotDataWithChunkManager(
				ctx,
				resolved.ForeignCM,
				job.GetSnapshotS3Location(),
				true,
			)
		} else {
			loaded, err = t.SnapshotMeta.ReadSnapshotData(ctx, job.GetSourceCollectionId(), job.GetSnapshotName(), true)
		}
		if err != nil {
			return nil, err
		}
		if expected := job.GetSnapshotFingerprint(); expected != "" {
			matched, fingerprintErr := snapshotstorage.VerifySnapshotFingerprint(loaded, expected)
			if fingerprintErr != nil {
				return nil, fingerprintErr
			}
			if !matched {
				return nil, merr.WrapErrDataIntegrityMsg("external snapshot changed after restore job creation")
			}
			if snapshotstorage.IsLegacySnapshotFingerprint(expected) {
				loaded = snapshotstorage.StripSegmentStats(loaded)
			}
		}
		return loaded, nil
	})
	if err != nil {
		return nil, err
	}
	storageConfig := meta.CreateStorageConfig()
	sourceRootPath := ""
	if job.GetExternal() {
		// DataNode uses SourceRootPath both to detect a foreign source bucket and
		// to rebase source object keys into the target storage root.
		sourceRootPath, err = deriveSnapshotSourceRootURI(job.GetSnapshotS3Location(), snapshotData.Layout)
		if err != nil {
			return nil, err
		}
	}

	snapshotData = snapshotstorage.WithoutJSONFlatIndexFiles(snapshotData)

	// Build source segment map for quick lookup
	sourceSegmentMap := make(map[int64]*datapb.SegmentDescription)
	for _, segDesc := range snapshotData.Segments {
		sourceSegmentMap[segDesc.GetSegmentId()] = segDesc
	}

	// Dynamically build sources and targets from id_mappings
	idMappings := task.GetIdMappings()
	sources := make([]*datapb.CopySegmentSource, 0, len(idMappings))
	targets := make([]*datapb.CopySegmentTarget, 0, len(idMappings))
	var sourceSchema *schemapb.CollectionSchema
	if snapshotData.Collection != nil {
		sourceSchema = snapshotData.Collection.GetSchema()
	}
	isExternalCollection := typeutil.IsExternalCollection(sourceSchema)
	var targetCollection *meta.CollectionInfo
	if t.Meta != nil && t.Meta.Collections != nil {
		targetCollection = t.Meta.GetCollection(job.GetCollectionId())
	}
	anyRecomputeStats := false

	for _, mapping := range idMappings {
		sourceSegID := mapping.GetSourceSegmentId()
		targetSegID := mapping.GetTargetSegmentId()
		partitionID := mapping.GetPartitionId()

		// Get source segment description from snapshot
		sourceSegDesc, ok := sourceSegmentMap[sourceSegID]
		if !ok {
			return nil, merr.WrapErrServiceInternal(
				fmt.Sprintf("source segment %d not found in snapshot %s", sourceSegID, job.GetSnapshotName()))
		}

		recomputeStats := !isExternalCollection &&
			sourceSegDesc.GetStorageVersion() >= storage.StorageV3 &&
			sourceSegDesc.GetManifestPath() != "" &&
			(!snapshotstorage.HasNonEmptySegmentStats(sourceSegDesc.GetStats()) ||
				(requiresRestoreInsertStats(sourceSegDesc.GetStorageVersion(), sourceSegDesc.GetSegmentLevel(), sourceSegDesc.GetNumOfRows()) &&
					isIncompleteInsertStats(sourceSegDesc.GetStats(), sourceSchema)))
		if recomputeStats {
			anyRecomputeStats = true
		}

		// Build source with full binlog information
		source := &datapb.CopySegmentSource{
			CollectionId:         snapshotData.SnapshotInfo.GetCollectionId(),
			PartitionId:          sourceSegDesc.GetPartitionId(),
			SegmentId:            sourceSegDesc.GetSegmentId(),
			InsertBinlogs:        sourceSegDesc.GetBinlogs(),
			StatsBinlogs:         sourceSegDesc.GetStatslogs(),
			DeltaBinlogs:         sourceSegDesc.GetDeltalogs(),
			IndexFiles:           sourceSegDesc.GetIndexFiles(),        // vector/scalar index file info
			Bm25Binlogs:          sourceSegDesc.GetBm25Statslogs(),     // BM25 stats logs
			TextIndexFiles:       sourceSegDesc.GetTextIndexFiles(),    // Text index files
			JsonKeyIndexFiles:    sourceSegDesc.GetJsonKeyIndexFiles(), // JSON key index files
			ManifestPath:         sourceSegDesc.GetManifestPath(),      // manifest path for StorageV3+
			StorageVersion:       sourceSegDesc.GetStorageVersion(),    // storage version for binlog format decision
			IsExternalCollection: isExternalCollection,
			SourceRootPath:       sourceRootPath,
			NumOfRows:            sourceSegDesc.GetNumOfRows(),
			RecomputeStats:       recomputeStats,
		}
		sources = append(sources, source)

		// Collect all unique source build IDs from index files and allocate new ones
		// to avoid buildID reuse across copy segments, which would corrupt the
		// 1:1 segmentBuildInfo map in DataCoord indexMeta.
		newBuildIDs := make(map[int64]int64)
		allocNewBuildID := func(srcBuildID int64) error {
			if _, exists := newBuildIDs[srcBuildID]; !exists {
				newID, err := t.Alloc.AllocID(ctx)
				if err != nil {
					return merr.Wrapf(err, "failed to allocate new buildID for source buildID %d", srcBuildID)
				}
				newBuildIDs[srcBuildID] = newID
			}
			return nil
		}
		for _, indexFile := range sourceSegDesc.GetIndexFiles() {
			if err := allocNewBuildID(indexFile.GetBuildID()); err != nil {
				return nil, err
			}
		}
		for _, textIndex := range sourceSegDesc.GetTextIndexFiles() {
			if textIndex.GetBuildID() != 0 {
				if err := allocNewBuildID(textIndex.GetBuildID()); err != nil {
					return nil, err
				}
			}
		}
		for _, jsonKeyIndex := range sourceSegDesc.GetJsonKeyIndexFiles() {
			if jsonKeyIndex.GetBuildID() != 0 {
				if err := allocNewBuildID(jsonKeyIndex.GetBuildID()); err != nil {
					return nil, err
				}
			}
		}
		// Build target with IDs and buildID mappings
		target := &datapb.CopySegmentTarget{
			CollectionId:   job.GetCollectionId(),
			PartitionId:    partitionID,
			SegmentId:      targetSegID,
			NewBuildIds:    newBuildIDs,
			TargetRootPath: storageConfig.GetRootPath(),
		}
		mlog.Info(ctx, "prepare copy segment source and target",
			WrapCopySegmentTaskLog(task,
				mlog.Int64("sourceCollectionID", source.GetCollectionId()),
				mlog.Int64("sourcePartitionID", source.GetPartitionId()),
				mlog.Int64("sourceSegmentID", source.GetSegmentId()),
				mlog.Int64("targetCollectionID", target.GetCollectionId()),
				mlog.Int64("targetPartitionID", target.GetPartitionId()),
				mlog.Int64("targetSegmentID", target.GetSegmentId()),
				mlog.Int("newBuildIDCount", len(newBuildIDs)),
				mlog.Bool("hasManifestPath", source.GetManifestPath() != ""),
				mlog.Int64("storageVersion", source.GetStorageVersion()))...)
		targets = append(targets, target)
	}

	req := &datapb.CopySegmentRequest{
		ClusterID:     Params.CommonCfg.ClusterPrefix.GetValue(),
		JobID:         task.GetJobId(),
		TaskID:        task.GetTaskId(),
		Sources:       sources,
		Targets:       targets,
		StorageConfig: storageConfig,
		TaskSlot:      task.GetTaskSlot(),
		ExternalSpec:  job.GetExternalSpec(),
	}
	if anyRecomputeStats {
		req.Schema = sourceSchema
		if req.Schema == nil && targetCollection != nil {
			req.Schema = targetCollection.Schema
		}
		var pluginProps []*commonpb.KeyValuePair
		if targetCollection != nil && targetCollection.Schema != nil &&
			hookutil.GetEzByCollProperties(targetCollection.Schema.GetProperties(), job.GetCollectionId()) != nil {
			pluginProps = targetCollection.Schema.GetProperties()
		} else if sourceSchema != nil {
			pluginProps = sourceSchema.GetProperties()
		}
		if err := meta.WrapPluginContext(job.GetCollectionId(), pluginProps, req); err != nil {
			return nil, err
		}
	}
	return req, nil
}

func deriveSnapshotSourceRootURI(snapshotS3Location string, layout datapb.SnapshotLayout) (string, error) {
	root, found := snapshotstorage.DeriveSnapshotRootPath(snapshotS3Location)
	if !found {
		return "", merr.WrapErrServiceInternalMsg("validated snapshot URI has no snapshot root")
	}
	objectKey := strings.TrimSuffix(root, "/")
	if layout == datapb.SnapshotLayout_SnapshotLayoutSelfContained {
		// Exported bundles store data under bundleRoot/files, while referenced
		// snapshots point directly at the original Milvus storage root.
		objectKey = path.Join(objectKey, snapshotstorage.ExportedSnapshotFilesPath)
	}
	parsed, err := url.Parse(snapshotS3Location)
	if err != nil {
		return "", merr.WrapErrServiceInternalErr(err, "failed to parse validated snapshot URI")
	}

	bucket, _, endpointHost, err := snapshotstorage.ParseForeignURI(snapshotS3Location)
	if err != nil {
		return "", merr.WrapErrServiceInternalErr(err, "failed to parse validated snapshot URI")
	}
	if endpointHost != "" {
		parsed.Path = "/" + path.Join(bucket, objectKey)
	} else {
		parsed.Path = "/" + objectKey
	}
	parsed.RawQuery = ""
	parsed.Fragment = ""
	return strings.TrimSuffix(parsed.String(), "/"), nil
}

// isCopyTaskActive reports whether the task is still present and InProgress
// under a present, non-terminal owning job (fail-closed against GC'd or terminal metadata).
func isCopyTaskActive(ctx context.Context, copyMeta CopySegmentMeta, task CopySegmentTask) bool {
	currentTask := copyMeta.GetTask(ctx, task.GetTaskId())
	if currentTask == nil || currentTask.GetState() != datapb.CopySegmentTaskState_CopySegmentTaskInProgress {
		return false
	}
	job := copyMeta.GetJob(ctx, task.GetJobId())
	return job != nil && !isTerminalCopyJobState(job.GetState())
}

// isUnpublishedTarget reports whether a segment still belongs exclusively to an
// active restore flow (not Dropped, and still Importing or IsImporting).
func isUnpublishedTarget(segment *meta.SegmentInfo) bool {
	return segment != nil && segment.GetState() != commonpb.SegmentState_Dropped &&
		(segment.GetState() == commonpb.SegmentState_Importing || segment.GetIsImporting())
}

func failActiveCopyTaskAndJob(ctx context.Context, copyMeta CopySegmentMeta, task CopySegmentTask, cause error) {
	applied, updateErr := copyMeta.UpdateTaskInStateIfJobActive(ctx, task.GetTaskId(),
		datapb.CopySegmentTaskState_CopySegmentTaskInProgress,
		UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskFailed),
		UpdateCopyTaskReason(cause.Error()))
	if updateErr != nil {
		mlog.Warn(ctx, "failed to update task state to Failed",
			mlog.FieldTaskID(task.GetTaskId()), mlog.Err(updateErr))
	}
	if !applied {
		return
	}
	if updateErr := copyMeta.UpdateJobStateAndReleaseRef(ctx, task.GetJobId(),
		UpdateCopyJobState(datapb.CopySegmentJobState_CopySegmentJobFailed),
		UpdateCopyJobReason(cause.Error())); updateErr != nil {
		mlog.Warn(ctx, "failed to update job state to Failed",
			mlog.FieldJobID(task.GetJobId()), mlog.Err(updateErr))
	}
}

func sanitizeWorkerV3Stats(raw *datapb.Statistics, numOfRows int64) *datapb.Statistics {
	stats := cloneStats(raw)
	if stats == nil {
		return nil
	}
	if stats.InsertBinlogSize < 0 {
		stats.InsertBinlogSize = 0
	}
	if stats.StatsBinlogSize < 0 {
		stats.StatsBinlogSize = 0
	}
	if stats.DeltaBinlogSize < 0 {
		stats.DeltaBinlogSize = 0
	}
	if stats.DeleteNumRows < 0 {
		stats.DeleteNumRows = 0
	}
	if stats.InsertBinlogCount < 0 {
		stats.InsertBinlogCount = 0
	}
	if stats.DeltaBinlogCount < 0 {
		stats.DeltaBinlogCount = 0
	}
	stats.InsertBinlogSize = snapshotstorage.CapSegmentStatsSize(0, 0, stats.InsertBinlogSize)
	stats.StatsBinlogSize = snapshotstorage.CapSegmentStatsSize(stats.InsertBinlogSize, 0, stats.StatsBinlogSize)
	stats.DeltaBinlogSize = snapshotstorage.CapSegmentStatsSize(stats.InsertBinlogSize, stats.StatsBinlogSize, stats.DeltaBinlogSize)
	for _, q := range stats.GetTimestampQuantiles() {
		if q < 0 {
			stats.TimestampQuantiles = nil
			break
		}
	}
	if len(stats.GetNullCounts()) > 0 {
		for fID, count := range stats.NullCounts {
			if count < 0 || (numOfRows >= 0 && count > numOfRows) {
				delete(stats.NullCounts, fID)
			}
		}
		if len(stats.NullCounts) == 0 {
			stats.NullCounts = nil
		}
	}
	if len(stats.GetValidElementCounts()) > 0 {
		for fID, count := range stats.ValidElementCounts {
			if count < 0 {
				delete(stats.ValidElementCounts, fID)
			}
		}
		if len(stats.ValidElementCounts) == 0 {
			stats.ValidElementCounts = nil
		}
	}
	if groups := stats.GetLoadResource().GetColumnGroups(); len(groups) > 0 {
		for _, g := range groups {
			if len(g.GetFieldIds()) == 0 || g.GetMemorySize() <= 0 {
				stats.LoadResource = nil
				break
			}
		}
	}
	if !snapshotstorage.HasNonEmptySegmentStats(stats) {
		return nil
	}
	return stats
}

func reconcileDeltaStats(dst, a, b *datapb.Statistics) {
	if dst == nil {
		return
	}
	if maxDeletes := max(a.GetDeleteNumRows(), b.GetDeleteNumRows()); maxDeletes > dst.GetDeleteNumRows() {
		dst.DeleteNumRows = maxDeletes
	}
	if maxCount := max(a.GetDeltaBinlogCount(), b.GetDeltaBinlogCount()); maxCount > dst.GetDeltaBinlogCount() {
		dst.DeltaBinlogCount = maxCount
	}
	if maxBytes := max(a.GetDeltaBinlogSize(), b.GetDeltaBinlogSize()); maxBytes > 0 {
		if capped := snapshotstorage.CapSegmentStatsSize(dst.GetInsertBinlogSize(), dst.GetStatsBinlogSize(), maxBytes); capped > dst.GetDeltaBinlogSize() {
			dst.DeltaBinlogSize = capped
		}
	}
	for _, tsFrom := range []uint64{a.GetDeltaTimestampFrom(), b.GetDeltaTimestampFrom()} {
		if tsFrom != 0 && (dst.DeltaTimestampFrom == 0 || tsFrom < dst.DeltaTimestampFrom) {
			dst.DeltaTimestampFrom = tsFrom
		}
	}
	if tsTo := max(a.GetDeltaTimestampTo(), b.GetDeltaTimestampTo()); tsTo > dst.DeltaTimestampTo {
		dst.DeltaTimestampTo = tsTo
	}
}

// applyInstalledV3Stats reconciles seg.Stats after UpdateBinlogsOperator runs
// on a StorageV3 copy target. Caller hands ownership of preserved (already
// cloned via cloneStats).
//
// Authority order:
//  1. preserved (authoritative SegmentDescription.Stats from new snapshots)
//  2. workerStats (exact Stats recomputed from the copied manifest data for
//     legacy pre-Stats snapshots, or manifest copy sizes on fallback)
//  3. existing seg.Stats + schema-estimate fallback (rolling upgrade with older
//     DataNodes that do not populate CopySegmentResult.Stats)
func applyInstalledV3Stats(
	seg *meta.SegmentInfo,
	preserved *datapb.Statistics,
	result *datapb.CopySegmentResult,
	schema *schemapb.CollectionSchema,
) bool {
	if seg == nil || seg.GetStorageVersion() < storage.StorageV3 {
		return false
	}
	workerStats := sanitizeWorkerV3Stats(result.GetStats(), seg.GetNumOfRows())
	requiresInsert := requiresRestoreInsertStats(seg.GetStorageVersion(), seg.GetLevel(), seg.GetNumOfRows())

	var pbDeltaStats *datapb.Statistics
	if len(result.GetDeltalogs()) > 0 {
		pbDeltaStats = storage.BuildStatsFromFieldBinlogs(nil, nil, nil, result.GetDeltalogs())
	}

	if preserved != nil {
		target := preserved
		if requiresInsert && isIncompleteInsertStats(target, schema) {
			if workerStats.GetInsertBinlogSize() > 0 {
				replaceInsertMetadata(target, workerStats)
			} else {
				target.InsertBinlogSize = snapshotstorage.CapInsertBinlogSize(target, max(target.GetInsertBinlogSize(), sumFieldBinlogMemorySize(result.GetBinlogs()), estimateRestoreInsertSize(schema, seg.GetNumOfRows())))
			}
		} else if target.GetInsertBinlogSize() <= 0 && workerStats.GetInsertBinlogSize() > 0 {
			replaceInsertMetadata(target, workerStats)
		}
		if target.GetStatsBinlogSize() == 0 && workerStats.GetStatsBinlogSize() > 0 {
			target.StatsBinlogSize = snapshotstorage.CapSegmentStatsSize(target.GetInsertBinlogSize(), target.GetDeltaBinlogSize(), workerStats.GetStatsBinlogSize())
		}
		fillMissingPBStatsBinlogSize(target, result)
		if len(target.GetFormats()) == 0 && len(workerStats.GetFormats()) > 0 {
			target.Formats = append([]string(nil), workerStats.GetFormats()...)
		}
		if !snapshotstorage.HasDeltaSegmentStats(target) {
			if snapshotstorage.HasDeltaSegmentStats(workerStats) {
				reconcileDeltaStats(target, workerStats, nil)
				fillMissingDeltaTimestamps(target, pbDeltaStats)
			} else {
				reconcileDeltaStats(target, workerStats, pbDeltaStats)
			}
		}
		seg.Stats = target
		return true
	}

	if workerStats != nil {
		target := workerStats
		if target.GetInsertBinlogSize() <= 0 && requiresInsert {
			target.InsertBinlogSize = snapshotstorage.CapInsertBinlogSize(target, max(sumFieldBinlogMemorySize(result.GetBinlogs()), estimateRestoreInsertSize(schema, seg.GetNumOfRows())))
		}
		fillMissingPBStatsBinlogSize(target, result)
		// Worker stats already deduplicate manifest deltas against disjoint PB
		// compactTo deltalogs; avoid letting raw PB sums overwrite them.
		if !snapshotstorage.HasDeltaSegmentStats(target) {
			reconcileDeltaStats(target, nil, pbDeltaStats)
		} else {
			fillMissingDeltaTimestamps(target, pbDeltaStats)
		}
		seg.Stats = target
		return true
	}

	// Rolling-upgrade fallback: older DataNode did not report result.Stats.
	// Retain row-level metadata only for FieldBinlogs that cover all segment rows
	// (preventing partial post-restart binlogs from leaking incomplete counts),
	// while using max(PB bytes, schema estimate) for InsertBinlogSize.
	target := &datapb.Statistics{}
	if fullBinlogs := fullRowFieldBinlogs(result.GetBinlogs(), seg.GetNumOfRows()); len(fullBinlogs) > 0 {
		fullStats := storage.BuildStatsFromFieldBinlogs(fullBinlogs, nil, nil, nil)
		target.InsertBinlogCount = fullStats.GetInsertBinlogCount()
		target.Formats = fullStats.GetFormats()
		target.TimestampFrom = fullStats.GetTimestampFrom()
		target.TimestampTo = fullStats.GetTimestampTo()
		target.TimestampQuantiles = fullStats.GetTimestampQuantiles()
		target.NullCounts = fullStats.GetNullCounts()
		target.ValidElementCounts = fullStats.GetValidElementCounts()
	}
	if requiresInsert {
		target.InsertBinlogSize = snapshotstorage.CapInsertBinlogSize(target, max(sumFieldBinlogMemorySize(result.GetBinlogs()), estimateRestoreInsertSize(schema, seg.GetNumOfRows())))
	}
	fillMissingPBStatsBinlogSize(target, result)
	if pbDeltaStats != nil {
		reconcileDeltaStats(target, nil, pbDeltaStats)
	}
	seg.Stats = target
	return true
}

func fillMissingDeltaTimestamps(dst, src *datapb.Statistics) {
	if dst == nil || src == nil {
		return
	}
	if dst.GetDeltaTimestampFrom() == 0 && dst.GetDeltaTimestampTo() == 0 {
		dst.DeltaTimestampFrom = src.GetDeltaTimestampFrom()
		dst.DeltaTimestampTo = src.GetDeltaTimestampTo()
	}
}

func fillMissingPBStatsBinlogSize(dst *datapb.Statistics, result *datapb.CopySegmentResult) {
	if dst == nil || dst.GetStatsBinlogSize() > 0 || result == nil {
		return
	}
	if len(result.GetStatslogs()) == 0 && len(result.GetBm25Logs()) == 0 {
		return
	}
	if pbStats := storage.BuildStatsFromFieldBinlogs(nil, result.GetStatslogs(), result.GetBm25Logs(), nil); pbStats.GetStatsBinlogSize() > 0 {
		dst.StatsBinlogSize = snapshotstorage.CapSegmentStatsSize(dst.GetInsertBinlogSize(), dst.GetDeltaBinlogSize(), pbStats.GetStatsBinlogSize())
	}
}

func fullRowFieldBinlogs(binlogs []*datapb.FieldBinlog, numOfRows int64) []*datapb.FieldBinlog {
	if numOfRows <= 0 || len(binlogs) == 0 {
		return nil
	}
	var full []*datapb.FieldBinlog
	for _, fb := range binlogs {
		var rows int64
		for _, b := range fb.GetBinlogs() {
			if n := b.GetEntriesNum(); n > 0 {
				rows += n
			}
		}
		if rows >= numOfRows {
			full = append(full, fb)
		}
	}
	return full
}

func replaceInsertMetadata(dst, src *datapb.Statistics) {
	if dst == nil || src == nil {
		return
	}
	dst.InsertBinlogSize = snapshotstorage.CapInsertBinlogSize(dst, src.GetInsertBinlogSize())
	if src.GetInsertBinlogCount() > 0 {
		dst.InsertBinlogCount = src.GetInsertBinlogCount()
	}
	if src.GetTimestampFrom() > 0 {
		dst.TimestampFrom = src.GetTimestampFrom()
	}
	if src.GetTimestampTo() > 0 {
		dst.TimestampTo = src.GetTimestampTo()
	}
	if len(src.GetTimestampQuantiles()) > 0 {
		dst.TimestampQuantiles = append([]int64(nil), src.GetTimestampQuantiles()...)
	}
	if len(src.GetNullCounts()) > 0 {
		dst.NullCounts = make(map[int64]int64, len(src.GetNullCounts()))
		for fID, count := range src.GetNullCounts() {
			dst.NullCounts[fID] = count
		}
	}
	if len(src.GetValidElementCounts()) > 0 {
		dst.ValidElementCounts = make(map[int64]int64, len(src.GetValidElementCounts()))
		for fID, count := range src.GetValidElementCounts() {
			dst.ValidElementCounts[fID] = count
		}
	}
	if len(src.GetLoadResource().GetColumnGroups()) > 0 {
		dst.LoadResource = proto.Clone(src.GetLoadResource()).(*datapb.LoadResourceStatistics)
	}
	if len(src.GetFormats()) > 0 {
		dst.Formats = append([]string(nil), src.GetFormats()...)
	}
}

// SyncCopySegmentTask synchronizes task results from DataNode to DataCoord metadata.
//
// Process flow (on successful completion):
//  1. For each segment result from DataNode:
//     a. Compress binlog paths and fill logID
//     b. Update segment binlogs (insert/stats/delta/BM25)
//     c. Keep the target importing until its job publishes all segments
//     d. Sync vector/scalar indexes to indexMeta
//     e. Sync text indexes to segment metadata
//     f. Sync JSON key indexes to segment metadata
//  2. Record task execution metrics (executing duration, total duration)
//  3. Mark task as completed with completion timestamp
//
// Process flow (on failure):
//  1. Mark task as failed with reason
//  2. Return error (job will be failed by caller)
//
// Parameters:
//   - task: Copy segment task being synced
//   - resp: QueryCopySegmentResponse from DataNode
//   - copyMeta: Metadata manager for updating task state
//   - meta: Segment metadata for updating binlogs and indexes
//
// Returns:
//   - nil on success
//   - error on failure (task and job will be marked as failed)
//
// Why sync multiple index types:
// - Vector/scalar indexes: Traditional dense/sparse vector and scalar indexes
// - Text indexes: Full-text search indexes for VARCHAR fields
// - JSON key indexes: Indexes on JSON field keys
// - All must be copied and registered for query functionality
//
// Error handling:
// - Any error during sync marks both task and job as failed
// - Ensures data integrity (no partial restore)
// - Provides clear error messages for troubleshooting
func SyncCopySegmentTask(task CopySegmentTask, resp *datapb.QueryCopySegmentResponse, copyMeta CopySegmentMeta, mt *meta.Meta, indexMeta *index.IndexMeta) error {
	ctx := context.TODO()

	// Update task state based on response
	switch resp.GetState() {
	case datapb.CopySegmentTaskState_CopySegmentTaskCompleted:
		if !isCopyTaskActive(ctx, copyMeta, task) {
			mlog.Info(ctx, "ignoring stale copy task completion",
				mlog.FieldTaskID(task.GetTaskId()), mlog.FieldJobID(task.GetJobId()))
			return nil
		}

		var fallbackSchema *schemapb.CollectionSchema
		if mt != nil && mt.Collections != nil {
			if coll := mt.GetCollection(task.GetCollectionId()); coll != nil {
				fallbackSchema = coll.Schema
			}
		}
		// Update binlog, manifest, and inline index metadata for all segments atomically per segment.
		for _, result := range resp.GetSegmentResults() {
			if !isCopyTaskActive(ctx, copyMeta, task) {
				mlog.Info(ctx, "ignoring stale copy task completion mid-sync",
					mlog.FieldTaskID(task.GetTaskId()), mlog.FieldJobID(task.GetJobId()))
				return nil
			}
			segID := result.GetSegmentId()
			// FinishJob publishes the segments after all copy tasks complete.
			// Require the target to still be unpublished under SegMu so stale
			// completions cannot mutate Dropped, GC'd, or already-published segments.
			requireUnpublishedTarget := func(pack *meta.UpdateSegmentPack) bool {
				current := pack.Meta.Segments.GetSegment(segID)
				if !isUnpublishedTarget(current) {
					return pack.Fail(merr.WrapErrSegmentNotFound(segID, "copy segment target is missing, dropped, or already published"))
				}
				return true
			}
			op1 := meta.UpdateBinlogsOperator(segID, result.GetBinlogs(),
				result.GetStatslogs(), result.GetDeltalogs(), result.GetBm25Logs())
			opBinlogs := func(pack *meta.UpdateSegmentPack) bool {
				current := pack.Get(segID)
				var preserved *datapb.Statistics
				if current != nil && current.GetStorageVersion() >= storage.StorageV3 && snapshotstorage.HasNonEmptySegmentStats(current.GetStats()) {
					preserved = cloneStats(current.GetStats())
				}
				changed := op1(pack)
				seg := pack.Get(segID)
				if applyInstalledV3Stats(seg, preserved, result, fallbackSchema) {
					return true
				}
				return changed
			}
			operators := []meta.UpdateOperator{
				requireUnpublishedTarget,
				opBinlogs,
			}
			if manifestPath := result.GetManifestPath(); manifestPath != "" {
				operators = append(operators, meta.UpdateManifest(segID, manifestPath))
			}
			if textInfos := result.GetTextIndexInfos(); len(textInfos) > 0 {
				operators = append(operators, func(pack *meta.UpdateSegmentPack) bool {
					return meta.SetTextIndexLogs(textInfos)(pack.Get(segID))
				})
			}
			if jsonKeyInfos := result.GetJsonKeyIndexInfos(); len(jsonKeyInfos) > 0 {
				operators = append(operators, func(pack *meta.UpdateSegmentPack) bool {
					return meta.SetJSONKeyIndexLogs(jsonKeyInfos)(pack.Get(segID))
				})
			}
			err := mt.UpdateSegmentsInfo(ctx, operators...)
			if err != nil {
				if !isCopyTaskActive(ctx, copyMeta, task) {
					mlog.Info(ctx, "ignoring stale copy segment metadata update error",
						WrapCopySegmentTaskLog(task, mlog.FieldSegmentID(segID), mlog.Err(err))...)
					return nil
				}
				failActiveCopyTaskAndJob(ctx, copyMeta, task, err)
				mlog.Warn(ctx, "update copy segment metadata failed",
					WrapCopySegmentTaskLog(task, mlog.FieldSegmentID(segID), mlog.Err(err))...)
				return err
			}

			// Sync vector/scalar indexes (re-checks active task and unpublished target before each insert)
			if err = syncVectorScalarIndexes(ctx, result, task, mt, copyMeta, indexMeta); err != nil {
				return err
			}

			mlog.Info(ctx, "update copy segment info done",
				WrapCopySegmentTaskLog(task, mlog.Int64("segmentID", result.GetSegmentId()),
					mlog.Int64("importedRows", result.GetImportedRows()),
					mlog.Int("binlogFields", len(result.GetBinlogs())),
					mlog.Bool("hasManifestPath", result.GetManifestPath() != ""))...)
		}

		// Mark task as completed and record copying duration
		applied, err := copyMeta.UpdateTaskInStateIfJobActive(ctx, task.GetTaskId(), datapb.CopySegmentTaskState_CopySegmentTaskInProgress,
			UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskCompleted), UpdateCopyTaskCompleteTs(uint64(time.Now().UnixNano())))
		if err != nil {
			return err
		}
		if !applied {
			mlog.Info(ctx, "ignoring stale copy task completion", mlog.FieldTaskID(task.GetTaskId()))
			return nil
		}
		copyingDuration := task.GetTR().RecordSpan()
		metrics.CopySegmentTaskLatency.WithLabelValues(metrics.Executing).Observe(float64(copyingDuration.Milliseconds()))
		// Record total latency (from task creation to completion)
		totalDuration := task.GetTR().ElapseSpan()
		metrics.CopySegmentTaskLatency.WithLabelValues(metrics.Done).Observe(float64(totalDuration.Milliseconds()))
		mlog.Info(ctx, "copy segment task completed",
			WrapCopySegmentTaskLog(task,
				mlog.Duration("taskTimeCost/copying", copyingDuration),
				mlog.Duration("taskTimeCost/total", totalDuration))...)

		return nil

	case datapb.CopySegmentTaskState_CopySegmentTaskFailed:
		_, err := copyMeta.UpdateTaskInStateIfJobActive(ctx, task.GetTaskId(),
			datapb.CopySegmentTaskState_CopySegmentTaskInProgress,
			UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskFailed),
			UpdateCopyTaskReason(resp.GetReason()))
		return err
	}
	return nil
}

// syncVectorScalarIndexes synchronizes vector and scalar index metadata to indexMeta.
//
// Process flow:
//  1. Find partition ID from task's ID mappings
//  2. For each index in segment result:
//     a. Build SegmentIndex model with index paths and metadata
//     b. Add to indexMeta (persistent storage)
//     c. Log success or failure
//
// Parameters:
//   - ctx: Context for cancellation
//   - result: Segment copy result from DataNode
//   - task: Copy segment task
//   - meta: Metadata manager containing indexMeta
//   - copyMeta: For marking task/job as failed on error
//
// Returns:
//   - nil on success
//   - error on failure (task and job will be marked as failed)
//
// Index types handled:
// - Vector indexes: Dense/sparse vector indexes (HNSW, IVF, etc.)
// - Scalar indexes: Inverted indexes on scalar fields
//
// Why separate from binlogs:
// - Indexes have separate lifecycle from binlogs
// - Index metadata stored in separate indexMeta structure
// - Enables independent index management and rebuilding
func syncVectorScalarIndexes(ctx context.Context, result *datapb.CopySegmentResult,
	task CopySegmentTask, mt *meta.Meta, copyMeta CopySegmentMeta, indexMeta *index.IndexMeta,
) error {
	if len(result.GetIndexInfos()) == 0 {
		return nil
	}

	// Build indexName -> target indexID mapping from target collection's index definitions.
	// The source snapshot stores the source collection's indexID, but the target collection
	// has new indexIDs allocated during RestoreIndexes(). We must use the target indexID
	// so that segmentIndexes entries match the index definitions in indexes map.
	// Using indexName (instead of fieldID) as key because a single JSON field can have
	// multiple indexes on different paths, and indexName is preserved during RestoreIndexes.
	targetIndexes := indexMeta.GetPhysicalIndexesForCollection(task.GetCollectionId())
	indexNameToTargetID := make(map[string]int64, len(targetIndexes))
	for _, idx := range targetIndexes {
		indexNameToTargetID[idx.IndexName] = idx.IndexID
	}

	// Find partition ID from task's ID mappings
	var partitionID int64
	for _, mapping := range task.GetIdMappings() {
		if mapping.GetTargetSegmentId() == result.GetSegmentId() {
			partitionID = mapping.GetPartitionId()
			break
		}
	}
	numRows := result.GetImportedRows()
	if mt.Segments != nil {
		// StorageV3 bundles intentionally omit legacy PB insert binlogs, so
		// DataNode cannot derive row count from EntriesNum. The target segment was
		// pre-registered from snapshot metadata and remains the authoritative value.
		if segment := mt.GetSegment(ctx, result.GetSegmentId()); segment != nil {
			numRows = segment.GetNumOfRows()
		}
	}

	// Sync each vector/scalar index
	for _, indexInfo := range result.GetIndexInfos() {
		// Resolve target indexID by indexName instead of fieldID.
		// This correctly handles JSON path indexes where one field has multiple indexes.
		targetIndexID, ok := indexNameToTargetID[indexInfo.GetIndexName()]
		if !ok {
			mlog.Warn(ctx, "no index definition found for index name in target collection, skip syncing",
				WrapCopySegmentTaskLog(task,
					mlog.String("indexName", indexInfo.GetIndexName()),
					mlog.FieldFieldID(indexInfo.GetFieldId()),
					mlog.Int64("sourceIndexID", indexInfo.GetIndexId()))...)
			continue
		}

		now := time.Now().Unix()
		segIndex := &model.SegmentIndex{
			SegmentID:                 result.GetSegmentId(),
			CollectionID:              task.GetCollectionId(),
			PartitionID:               partitionID,
			IndexID:                   targetIndexID,
			BuildID:                   indexInfo.GetBuildId(),
			IndexType:                 indexInfo.GetIndexType(),
			IndexState:                commonpb.IndexState_Finished,
			IndexFileKeys:             indexInfo.GetIndexFilePaths(),
			IndexSerializedSize:       uint64(indexInfo.GetIndexSize()),
			IndexMemSize:              uint64(indexInfo.GetIndexSize()),
			IndexVersion:              indexInfo.GetVersion(),
			CurrentIndexVersion:       indexInfo.GetCurrentIndexVersion(),
			CurrentScalarIndexVersion: indexInfo.GetCurrentScalarIndexVersion(),
			EncryptionState:           indexInfo.GetEncryptionState(),
			CreatedUTCTime:            uint64(now),
			FinishedUTCTime:           uint64(now),
			NumRows:                   numRows,
			IndexStorePathVersion:     indexInfo.GetIndexStorePathVersion(),
		}

		if copyMeta != nil {
			if !isCopyTaskActive(ctx, copyMeta, task) {
				mlog.Info(ctx, "ignoring stale vector/scalar index sync for inactive copy task",
					WrapCopySegmentTaskLog(task, mlog.FieldSegmentID(result.GetSegmentId()))...)
				return nil
			}
			if mt.Segments != nil && !isUnpublishedTarget(mt.GetSegment(ctx, result.GetSegmentId())) {
				mlog.Info(ctx, "ignoring stale vector/scalar index sync for non-importing segment",
					WrapCopySegmentTaskLog(task, mlog.FieldSegmentID(result.GetSegmentId()))...)
				return nil
			}
		}

		err := indexMeta.AddSegmentIndex(ctx, segIndex)
		if err != nil {
			mlog.Warn(ctx, "failed to add segment index",
				WrapCopySegmentTaskLog(task,
					mlog.FieldSegmentID(result.GetSegmentId()),
					mlog.String("indexName", indexInfo.GetIndexName()),
					mlog.FieldIndexID(targetIndexID),
					mlog.Err(err))...)

			if copyMeta != nil {
				failActiveCopyTaskAndJob(ctx, copyMeta, task, err)
			}
			return err
		}

		mlog.Info(ctx, "synced vector/scalar index",
			WrapCopySegmentTaskLog(task,
				mlog.FieldSegmentID(result.GetSegmentId()),
				mlog.String("indexName", indexInfo.GetIndexName()),
				mlog.FieldFieldID(indexInfo.GetFieldId()),
				mlog.FieldIndexID(targetIndexID),
				mlog.Int64("sourceIndexID", indexInfo.GetIndexId()),
				mlog.FieldBuildID(indexInfo.GetBuildId()))...)
	}
	return nil
}
