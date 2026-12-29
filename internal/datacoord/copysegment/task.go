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
	"io/fs"
	"math"
	"net/url"
	"path"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/samber/lo"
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
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	snapshotformat "github.com/milvus-io/milvus/pkg/v3/snapshotio/format"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Copy Segment Task Management
//
// This file implements the task layer for copy segment operations during snapshot restore.
// It manages the DataCoord-side lifecycle of copy tasks and coordinates with DataNodes for
// execution.
//
// TASK LIFECYCLE:
// 1. Pending: Task created by checker, waiting in inspector queue
// 2. InProgress: Task dispatched to DataNode via CreateTaskOnWorker
// 3. Executing: DataNode performs file copying (queried via QueryTaskOnWorker)
// 4. Completed/Failed: Final state reported by DataNode
// 5. Cleanup: Task dropped from DataNode via DropTaskOnWorker
//
// TASK RESPONSIBILITIES:
// - CreateTaskOnWorker: Assemble request from snapshot data and dispatch to DataNode
// - QueryTaskOnWorker: Poll DataNode for task status and sync results
// - DropTaskOnWorker: Clean up task resources on DataNode
// - SyncCopySegmentTask: Update segment binlogs and indexes after successful copy
//
// DATA FLOW:
// 1. Read snapshot data from S3 (contains source segment binlogs)
// 2. Build CopySegmentRequest with source/target segment mappings
// 3. DataNode copies files and generates new binlog paths
// 4. Sync binlogs, indexes (vector/scalar/text/JSON) to segment metadata
// 5. Mark segments as Flushed for query availability
//
// FAILURE HANDLING:
// - Durable Restore jobs retry transient execution and metadata failures.
// - Permanent failures and legacy jobs retain terminal failure handling.
// - Failed segments are dropped by inspector
// - Metrics recorded for pending and executing duration

// ===========================================================================================
// Task Filters and Update Actions
// ===========================================================================================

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
		record := t.(*Task).Task.Load()
		record.State = state
		admitAbandonedCopyCleanup(record)
	}
}

// A failed job may never receive a completed worker inventory. Authorize
// cleanup of its planned prefixes only after the worker is confirmed gone.
// An already admitted completed result keeps its own cleanup obligation.
func admitAbandonedCopyCleanup(record *datapb.CopySegmentTask) {
	if record.GetState() == datapb.CopySegmentTaskState_CopySegmentTaskFailed &&
		record.GetNodeId() == meta.NullNodeID && len(record.GetCleanupPrefixes()) > 0 {
		record.CleanupRequired = true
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
		record := t.(*Task).Task.Load()
		record.NodeId = nodeID
		admitAbandonedCopyCleanup(record)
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

// UpdateCopyTaskIndexWriteToManifest persists the index placement chosen
// before dispatch. It must not be recomputed while handling the worker result:
// the runtime switch may have changed while the task was running or while
// DataCoord was restarting.
func UpdateCopyTaskIndexWriteToManifest(enabled bool) UpdateCopySegmentTaskAction {
	return func(t CopySegmentTask) {
		t.(*Task).Task.Load().IndexWriteToManifest = proto.Bool(enabled)
		if enabled {
			t.(*Task).Task.Load().IndexStorePathVersion = indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED.Enum()
		}
	}
}

// ===========================================================================================
// Task Interface and Implementation
// ===========================================================================================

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
	GetIndexWriteToManifest() (bool, bool)
	GetIndexStorePathVersion() (indexpb.IndexStorePathVersion, bool)
	GetCleanupPrefixes() []string
	GetCleanupRequired() bool
	GetIdMappings() []*datapb.CopySegmentIDMapping // Lightweight ID mappings
	GetTR() *timerecord.TimeRecorder
	Clone() CopySegmentTask
}

// Task implements CopySegmentTask with atomic state updates.
type Task struct {
	Task atomic.Pointer[datapb.CopySegmentTask] // Atomic pointer for concurrent access
	// Keep a failed task in the scheduler until completed-output cleanup is durable.
	cleanupAdmissionPending atomic.Bool
	// Serialize scheduler dispatch, polling and teardown of this assignment.
	attemptMu sync.Mutex
	// Guarded by attemptMu. On recovery the current build IDs are unknown,
	// so retain their prefixes for bounded abandoned-attempt cleanup.
	retryNotBefore       time.Time
	attemptIndexPrefixes map[string]bool
	// Guarded by attemptMu; instructs AssembleCopySegmentRequest to poll cold
	// snapshot loads without blocking GlobalTaskScheduler's execPool/AwaitAll.
	nonBlockingSnapshotLoad atomic.Bool

	Ctx          context.Context
	CopyMeta     CopySegmentMeta          // For accessing job metadata and updating task state
	Meta         *meta.Meta               // For accessing segment metadata and collection schema
	indexMeta    *index.IndexMeta         // For accessing index definitions and segment indexes
	SnapshotMeta SnapshotSource           // For accessing snapshot data (source binlogs)
	Alloc        allocator.Allocator      // For allocating new build IDs to avoid buildID reuse
	Tr           *timerecord.TimeRecorder // For measuring task duration (pending, executing, total)
	Times        *taskcommon.Times        // For tracking task lifecycle timestamps
}

const (
	defaultCopySegmentSnapshotReadTimeout = 30 * time.Second
	defaultCopySnapshotLoadConcurrency    = 32
)

type copySnapshotLoadingError struct{}

func (copySnapshotLoadingError) Error() string { return "copy segment snapshot is loading" }

var (
	errCopySnapshotLoading error = copySnapshotLoadingError{}
	// Bounds concurrent background snapshot loads across jobs so stalled or
	// cancel-ignoring underlying I/O cannot grow goroutines without limit.
	copySnapshotLoadPermits = syncutil.NewSemaphore(defaultCopySnapshotLoadConcurrency)
)

type nonBlockingSnapshotLoadKey struct{}

func withNonBlockingSnapshotLoad(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, nonBlockingSnapshotLoadKey{}, true)
}

func isNonBlockingSnapshotLoad(ctx context.Context) bool {
	nonBlocking, _ := ctx.Value(nonBlockingSnapshotLoadKey{}).(bool)
	return nonBlocking
}

func copySegmentSnapshotReadTimeout() time.Duration {
	timeout := defaultCopySegmentSnapshotReadTimeout
	if Params != nil {
		if configured := Params.DataCoordCfg.SnapshotRefIndexLoadTimeout.GetAsDurationByParse(); configured > 0 {
			timeout = configured
		}
		if reqTimeout := Params.DataCoordCfg.RequestTimeoutSeconds.GetAsDuration(time.Second); reqTimeout > 0 && reqTimeout < timeout {
			timeout = reqTimeout
		}
	}
	return timeout
}

type snapshotLoadResult struct {
	data           *snapshotstorage.SnapshotData
	inlineSegments map[int64]*datapb.SnapshotSegmentMeta
	foreignConfig  *indexpb.StorageConfig
}

type CopySegmentSnapshotCache struct {
	mu             sync.Mutex
	lifecycleCtx   context.Context
	data           *snapshotstorage.SnapshotData
	inlineSegments map[int64]*datapb.SnapshotSegmentMeta
	foreignConfig  *indexpb.StorageConfig
	inFlight       *conc.Future[snapshotLoadResult]
	inFlightCancel context.CancelFunc
	closed         bool
}

// NewCopySegmentSnapshotCache seeds a copy job cache with an already-loaded
// internal snapshot so the job's first task does not reread manifest metadata.
func NewCopySegmentSnapshotCache(data *snapshotstorage.SnapshotData) *CopySegmentSnapshotCache {
	if data == nil {
		return &CopySegmentSnapshotCache{}
	}
	return &CopySegmentSnapshotCache{
		data:           data,
		inlineSegments: data.InlineV3Segments(),
	}
}

// BindContext attaches the component lifecycle context so a background load is
// canceled on component shutdown.
func (c *CopySegmentSnapshotCache) BindContext(ctx context.Context) {
	if c == nil || ctx == nil {
		return
	}
	c.mu.Lock()
	if c.lifecycleCtx == nil {
		c.lifecycleCtx = ctx
	}
	c.mu.Unlock()
}

// Close marks the cache closed and cancels any in-flight snapshot load without
// holding the cache mutex across remote I/O.
func (c *CopySegmentSnapshotCache) Close() {
	c.mu.Lock()
	c.closed = true
	c.data = nil
	c.inlineSegments = nil
	c.foreignConfig = nil
	cancel := c.inFlightCancel
	c.inFlight = nil
	c.inFlightCancel = nil
	c.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (c *CopySegmentSnapshotCache) startLoadLocked(
	ctx context.Context,
	loader func(context.Context) (*snapshotstorage.SnapshotData, *indexpb.StorageConfig, error),
) *conc.Future[snapshotLoadResult] {
	baseCtx := c.lifecycleCtx
	if baseCtx == nil {
		baseCtx = context.WithoutCancel(ctx)
	}
	loadCtx, loadCancel := context.WithCancel(baseCtx)
	future := conc.Go(func() (result snapshotLoadResult, err error) {
		defer copySnapshotLoadPermits.Release()
		defer loadCancel()
		defer func() {
			if r := recover(); r != nil {
				err = merr.WrapErrServiceInternalMsg("panic loading snapshot: %v", r)
			}
		}()
		data, config, loadErr := loader(loadCtx)
		if loadErr != nil {
			return snapshotLoadResult{}, loadErr
		}
		if ctxErr := loadCtx.Err(); ctxErr != nil {
			return snapshotLoadResult{}, ctxErr
		}
		if data == nil {
			return snapshotLoadResult{}, merr.WrapErrServiceInternalMsg("snapshot loader returned nil data")
		}
		return snapshotLoadResult{
			data:           data,
			inlineSegments: data.InlineV3Segments(),
			foreignConfig:  config,
		}, nil
	})
	c.inFlight = future
	c.inFlightCancel = loadCancel
	return future
}

func (c *CopySegmentSnapshotCache) settleDoneLocked(
	future *conc.Future[snapshotLoadResult],
	keepPermanentErr bool,
) (*snapshotstorage.SnapshotData, map[int64]*datapb.SnapshotSegmentMeta, *indexpb.StorageConfig, error) {
	if c.closed {
		return nil, nil, nil, context.Canceled
	}
	res, err := future.Await()
	if err != nil && keepPermanentErr && IsPermanentSnapshotError(err) {
		return nil, nil, nil, err
	}
	if c.inFlight == future {
		c.inFlight = nil
		c.inFlightCancel = nil
		if err == nil && c.data == nil {
			c.data = res.data
			c.inlineSegments = res.inlineSegments
			c.foreignConfig = res.foreignConfig
		}
	}
	if err == nil && c.data != nil {
		return c.data, c.inlineSegments, c.foreignConfig, nil
	}
	return res.data, res.inlineSegments, res.foreignConfig, err
}

func (c *CopySegmentSnapshotCache) awaitFuture(
	ctx context.Context,
	future *conc.Future[snapshotLoadResult],
) (*snapshotstorage.SnapshotData, map[int64]*datapb.SnapshotSegmentMeta, *indexpb.StorageConfig, error) {
	select {
	case <-future.Inner():
		c.mu.Lock()
		data, inlineSegments, foreignConfig, err := c.settleDoneLocked(future, false)
		c.mu.Unlock()
		return data, inlineSegments, foreignConfig, err
	case <-ctx.Done():
		return nil, nil, nil, ctx.Err()
	}
}

// prewarm initiates or polls a background snapshot load without blocking.
// It returns loading=true while the snapshot is not ready for task dispatch
// and started=true when this call acquired a permit and launched a new load,
// leaving completed permanent errors intact for CreateTaskOnWorker.
func (c *CopySegmentSnapshotCache) prewarm(
	ctx context.Context,
	loader func(context.Context) (*snapshotstorage.SnapshotData, *indexpb.StorageConfig, error),
) (loading bool, started bool, transientErr error) {
	_, _, _, started, err := c.loadInternal(ctx, true, true, loader)
	switch {
	case err == nil || IsPermanentSnapshotError(err):
		return false, started, nil
	case errors.Is(err, context.Canceled):
		c.mu.Lock()
		closed := c.closed
		c.mu.Unlock()
		return !closed, started, nil
	case errors.Is(err, errCopySnapshotLoading):
		return true, started, nil
	default:
		return true, started, err
	}
}

func (c *CopySegmentSnapshotCache) load(
	ctx context.Context,
	nonBlocking bool,
	keepPermanentErr bool,
	loader func(context.Context) (*snapshotstorage.SnapshotData, *indexpb.StorageConfig, error),
) (*snapshotstorage.SnapshotData, map[int64]*datapb.SnapshotSegmentMeta, *indexpb.StorageConfig, error) {
	data, inlineSegments, foreignConfig, _, err := c.loadInternal(ctx, nonBlocking, keepPermanentErr, loader)
	return data, inlineSegments, foreignConfig, err
}

func (c *CopySegmentSnapshotCache) loadInternal(
	ctx context.Context,
	nonBlocking bool,
	keepPermanentErr bool,
	loader func(context.Context) (*snapshotstorage.SnapshotData, *indexpb.StorageConfig, error),
) (*snapshotstorage.SnapshotData, map[int64]*datapb.SnapshotSegmentMeta, *indexpb.StorageConfig, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	permitHeld := false
	defer func() {
		if permitHeld {
			copySnapshotLoadPermits.Release()
		}
	}()

	for {
		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			return nil, nil, nil, false, context.Canceled
		}
		if err := ctx.Err(); err != nil {
			c.mu.Unlock()
			return nil, nil, nil, false, err
		}
		if c.data != nil {
			if c.inlineSegments == nil {
				c.inlineSegments = c.data.InlineV3Segments()
			}
			data, inlineSegments, foreignConfig := c.data, c.inlineSegments, c.foreignConfig
			c.mu.Unlock()
			return data, inlineSegments, foreignConfig, false, nil
		}
		if c.inFlight != nil {
			if c.inFlight.Done() {
				data, inlineSegments, foreignConfig, err := c.settleDoneLocked(c.inFlight, keepPermanentErr)
				c.mu.Unlock()
				return data, inlineSegments, foreignConfig, false, err
			}
			if nonBlocking {
				c.mu.Unlock()
				return nil, nil, nil, false, errCopySnapshotLoading
			}
			future := c.inFlight
			c.mu.Unlock()
			if permitHeld {
				copySnapshotLoadPermits.Release()
				permitHeld = false
			}
			data, inlineSegments, foreignConfig, err := c.awaitFuture(ctx, future)
			return data, inlineSegments, foreignConfig, false, err
		}
		if c.lifecycleCtx != nil && c.lifecycleCtx.Err() != nil {
			err := c.lifecycleCtx.Err()
			c.mu.Unlock()
			return nil, nil, nil, false, err
		}
		if !permitHeld {
			if nonBlocking {
				if !copySnapshotLoadPermits.TryAcquire() {
					c.mu.Unlock()
					return nil, nil, nil, false, errCopySnapshotLoading
				}
				permitHeld = true
			} else {
				c.mu.Unlock()
				if err := copySnapshotLoadPermits.Acquire(ctx); err != nil {
					return nil, nil, nil, false, err
				}
				permitHeld = true
				continue
			}
		}
		future := c.startLoadLocked(ctx, loader)
		permitHeld = false // ownership transferred to conc.Go defer
		c.mu.Unlock()
		if nonBlocking {
			return nil, nil, nil, true, errCopySnapshotLoading
		}
		data, inlineSegments, foreignConfig, err := c.awaitFuture(ctx, future)
		return data, inlineSegments, foreignConfig, true, err
	}
}

// ===========================================================================================
// Task Getters
// ===========================================================================================

func (t *Task) GetCleanupPrefixes() []string { return t.Task.Load().GetCleanupPrefixes() }
func (t *Task) GetCleanupRequired() bool     { return t.Task.Load().GetCleanupRequired() }

func UpdateCopyTaskCleanup(required bool) UpdateCopySegmentTaskAction {
	return func(task CopySegmentTask) { task.(*Task).Task.Load().CleanupRequired = required }
}

// Keep every dispatch's allocated index directories: a retry allocates new
// build IDs, and an earlier attempt may have uploaded files before losing its reply.
func appendCopyTaskCleanupPrefixes(prefixes []string) UpdateCopySegmentTaskAction {
	return func(task CopySegmentTask) {
		record := task.(*Task).Task.Load()
		record.CleanupPrefixes = slices.Compact(slices.Sorted(slices.Values(append(record.CleanupPrefixes, prefixes...))))
	}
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

// GetIndexWriteToManifest returns the dispatch-time placement and whether it
// was explicitly persisted. Tasks created by older DataCoords have no value.
func (t *Task) GetIndexWriteToManifest() (bool, bool) {
	task := t.Task.Load()
	return task.GetIndexWriteToManifest(), task.IndexWriteToManifest != nil
}

func (t *Task) GetIndexStorePathVersion() (indexpb.IndexStorePathVersion, bool) {
	task := t.Task.Load()
	return task.GetIndexStorePathVersion(), task.IndexStorePathVersion != nil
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
		indexMeta:    t.indexMeta,
		SnapshotMeta: t.SnapshotMeta,
		Alloc:        t.Alloc,
		Tr:           t.Tr,
		Times:        t.Times,
	}
	cloned.Task.Store(proto.Clone(t.Task.Load()).(*datapb.CopySegmentTask))
	return cloned
}

// ===========================================================================================
// task.Task Interface Implementation
// ===========================================================================================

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
	if t.GetState() == datapb.CopySegmentTaskState_CopySegmentTaskFailed && t.cleanupAdmissionPending.Load() {
		return taskcommon.InProgress
	}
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

// ===========================================================================================
// Task Lifecycle: Dispatch to DataNode
// ===========================================================================================

// CreateTaskOnWorker dispatches the task to a DataNode for execution.
//
// Process flow:
//  1. Retrieve parent job metadata
//  2. Read snapshot data from S3 to get source segment binlogs
//  3. Build source-target segment mappings from task's ID mappings
//  4. Assemble CopySegmentRequest with full binlog information
//  5. Persist the cleanup plan, then the InProgress assignment and task version
//  6. Send the fenced request to DataNode via cluster.CreateCopySegment
//  7. Record pending duration metric
//
// Parameters:
//   - nodeID: ID of DataNode selected by scheduler
//   - cluster: Cluster session manager for RPC communication
//
// Error handling:
//   - Permanent snapshot assembly errors mark the task and job failed
//   - Legacy external tasks rejected as unsupported mark the task and job failed
//   - Durable Restore jobs retry unsupported workers during rolling upgrades
//   - Transient assembly errors leave the task Pending. Ambiguous dispatch
//     errors retain the assignment for polling before another attempt.
//
// Why load the snapshot during dispatch:
// - Snapshot data contains full binlog paths needed for copy
// - The first task for a job reads it from storage to populate CopySegmentRequest
// - Tasks in the same job share a cache to avoid redundant remote reads
func (t *Task) CreateTaskOnWorker(nodeID int64, cluster session.Cluster, resource taskcommon.Resource) {
	t.attemptMu.Lock()
	defer t.attemptMu.Unlock()
	if time.Now().Before(t.retryNotBefore) || t.resumeCopyPublication() {
		return
	}
	ctx := t.Ctx
	mlog.Info(ctx, "processing pending copy segment task...", WrapCopySegmentTaskLog(t)...)
	job := t.CopyMeta.GetJob(ctx, t.GetJobId())
	if job == nil || job.GetState() == datapb.CopySegmentJobState_CopySegmentJobFailed ||
		job.GetState() == datapb.CopySegmentJobState_CopySegmentJobCompleted ||
		t.GetState() != datapb.CopySegmentTaskState_CopySegmentTaskPending || t.GetCleanupRequired() {
		return
	}
	if _, ok := t.GetIndexWriteToManifest(); !ok {
		if err := t.CopyMeta.UpdateTask(ctx, t.GetTaskId(),
			UpdateCopyTaskIndexWriteToManifest(index.WriteSegmentIndexToManifest())); err != nil {
			mlog.Warn(ctx, "failed to persist copy segment index placement before dispatch",
				WrapCopySegmentTaskLog(t, mlog.FieldNodeID(nodeID), mlog.Err(err))...)
			return
		}
	}
	req, err := func() (*datapb.CopySegmentRequest, error) {
		t.nonBlockingSnapshotLoad.Store(true)
		defer t.nonBlockingSnapshotLoad.Store(false)
		return AssembleCopySegmentRequest(t, job)
	}()
	if err != nil {
		if errors.Is(err, errCopySnapshotLoading) {
			mlog.Debug(ctx, "copy segment snapshot is loading in background, deferring dispatch",
				WrapCopySegmentTaskLog(t, mlog.FieldNodeID(nodeID))...)
			return
		}
		permanent := IsPermanentSnapshotError(err)
		if job.GetExternal() {
			err = snapshotstorage.RedactExternalError(err, job.GetExternalSpec())
		}
		mlog.Warn(ctx, "failed to assemble copy segment request",
			WrapCopySegmentTaskLog(t, mlog.FieldNodeID(nodeID), mlog.Err(err))...)
		if permanent {
			t.markTaskAndJobFailed(merr.Wrap(err, "failed to assemble copy segment request").Error())
		}
		return
	}
	if err := t.PrepareCopyCleanup(ctx, req); err != nil {
		mlog.Warn(ctx, "failed to persist copy cleanup plan", mlog.FieldTaskID(t.GetTaskId()), mlog.Err(err))
		return
	}
	// Persist the assignment together with the fence before sending anything.
	// A lost create response or a crash must resume by querying this worker.
	req.TaskVersion = t.GetTaskVersion() + 1
	if err := t.CopyMeta.UpdateTask(ctx, t.GetTaskId(), func(current CopySegmentTask) {
		if current.GetState() != datapb.CopySegmentTaskState_CopySegmentTaskPending || current.GetCleanupRequired() {
			return
		}
		task := current.(*Task).Task.Load()
		task.TaskVersion, task.NodeId = req.TaskVersion, nodeID
		task.State, task.Reason = datapb.CopySegmentTaskState_CopySegmentTaskInProgress, ""
	}); err != nil {
		mlog.Warn(ctx, "failed to persist copy assignment", mlog.FieldTaskID(t.GetTaskId()), mlog.Err(err))
		return
	}
	if t.GetState() != datapb.CopySegmentTaskState_CopySegmentTaskInProgress || t.GetTaskVersion() != req.TaskVersion {
		return
	}
	if err := cluster.CreateCopySegment(nodeID, req, t.GetCollectionId(), job.GetExternal(), resource); err != nil {
		mlog.Warn(ctx, "failed to create copy segment task on datanode",
			WrapCopySegmentTaskLog(t, mlog.FieldNodeID(nodeID), mlog.Err(err))...)
		if !isForwardRetryRestore(job) && job.GetExternal() && errors.Is(err, merr.ErrServiceUnimplemented) {
			t.markTaskAndJobFailed(merr.Wrap(err, "datanode does not support the requested copy segment task").Error())
		} else if errors.Is(err, merr.ErrServiceUnimplemented) || errors.Is(err, merr.ErrNodeNotFound) || errors.Is(err, merr.ErrServiceNotReady) {
			t.resetLostAttempt("", errors.Is(err, merr.ErrNodeNotFound))
		}
		return
	}
	// Record pending duration
	pendingDuration := t.GetTR().RecordSpan()
	metrics.CopySegmentTaskLatency.WithLabelValues(metrics.Pending).Observe(float64(pendingDuration.Milliseconds()))
	mlog.Info(ctx, "copy segment task start to execute",
		WrapCopySegmentTaskLog(t, mlog.Int64("scheduledNodeID", nodeID),
			mlog.Duration("taskTimeCost/pending", pendingDuration))...)
}

// ===========================================================================================
// Task Lifecycle: Query DataNode Status
// ===========================================================================================

// markTaskAndJobFailed marks both task and job as failed with the given reason.
// Durable Restore callers use this only for permanent or unsafe-to-replay failures.
func (t *Task) markTaskAndJobFailed(reason string) {
	updateErr := t.CopyMeta.UpdateTask(t.Ctx, t.GetTaskId(),
		UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskFailed),
		UpdateCopyTaskReason(reason))
	if updateErr != nil {
		mlog.Warn(t.Ctx, "failed to update copy segment task state to failed",
			WrapCopySegmentTaskLog(t, mlog.Err(updateErr))...)
		return
	}

	// Sync job state immediately (fail-fast)
	job := t.CopyMeta.GetJob(t.Ctx, t.GetJobId())
	if job != nil && job.GetState() != datapb.CopySegmentJobState_CopySegmentJobFailed {
		updateErr = t.CopyMeta.UpdateJobStateAndReleaseRef(t.Ctx, t.GetJobId(),
			UpdateCopyJobState(datapb.CopySegmentJobState_CopySegmentJobFailed),
			UpdateCopyJobReason(reason))
		if updateErr != nil {
			mlog.Warn(t.Ctx, "failed to update job state to Failed",
				mlog.FieldJobID(t.GetJobId()), mlog.Err(updateErr))
		}
	}
	mlog.Warn(t.Ctx, "copy segment task failed",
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
//     - Failed: Retry a transient durable Restore attempt; otherwise fail task/job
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
//   - Durable Restore worker failures are classified before rescheduling
//   - Permanent errors and lost admitted results fail the job for manual handling
//   - Legacy jobs retain their fail-fast behavior
//
// Success handling:
// - Calls SyncCopySegmentTask to update segment metadata
// - Updates binlogs, indexes (vector/scalar/text/JSON)
// - Marks segments as Flushed for query availability
// - Records executing and total duration metrics
//
// Completed results remain on the worker while transient metadata installation
// failures are retried; they are never replaced by a fresh copy attempt.
func (t *Task) QueryTaskOnWorker(cluster session.Cluster) {
	t.attemptMu.Lock()
	defer t.attemptMu.Unlock()
	if t.resumeCopyPublication() {
		return
	}
	nodeID := t.GetNodeId()
	req := &datapb.QueryCopySegmentRequest{
		TaskID: t.GetTaskId(), TaskVersion: t.GetTaskVersion(),
	}
	resp, err := cluster.QueryCopySegment(nodeID, req)
	if req.GetTaskVersion() != t.GetTaskVersion() || (resp.GetTaskVersion() > 0 && resp.GetTaskVersion() != req.GetTaskVersion()) {
		mlog.Warn(t.Ctx, "ignoring stale copy task response", mlog.FieldTaskID(t.GetTaskId()),
			mlog.Int64("expectedVersion", req.GetTaskVersion()), mlog.Int64("workerVersion", resp.GetTaskVersion()))
		return
	}
	// Handle RPC error separately to avoid nil resp dereference.
	if err != nil {
		if !isCopyTaskLostOnWorker(err) {
			// Transient transport failure (network blip, RPC timeout, node briefly
			// not ready). The worker-side task may well still be running, so keep
			// the task InProgress and let the next check round query again.
			// Resetting here would re-dispatch a task that is possibly still
			// executing on a live node, starting a concurrent duplicate copy.
			mlog.Warn(t.Ctx, "transient error querying copy segment task on datanode, will retry",
				WrapCopySegmentTaskLog(t, mlog.FieldNodeID(nodeID), mlog.Err(err))...)
			return
		}
		// An admitted completion may have published some targets before a crash.
		// Worker loss cannot turn it into a fresh attempt while its old cleanup
		// intent is armed. Fail it and retain the plan for ordinary GC instead.
		if t.GetCleanupRequired() || (t.GetState() == datapb.CopySegmentTaskState_CopySegmentTaskFailed && len(t.GetCleanupPrefixes()) > 0) {
			t.cleanupAdmissionPending.Store(true)
			if t.GetState() != datapb.CopySegmentTaskState_CopySegmentTaskFailed {
				t.markTaskAndJobFailed("copy worker lost after completed-result installation was admitted")
				if t.GetState() != datapb.CopySegmentTaskState_CopySegmentTaskFailed {
					return // The failed-state save must succeed before releasing the worker.
				}
			}
			if err := t.CopyMeta.UpdateTask(t.Ctx, t.GetTaskId(), UpdateCopyTaskCleanup(true), UpdateCopyTaskNodeID(meta.NullNodeID)); err != nil {
				t.cleanupAdmissionPending.Store(true)
				mlog.Warn(t.Ctx, "retry failed copy cleanup after worker loss", mlog.FieldTaskID(t.GetTaskId()), mlog.Err(err))
				return
			}
			t.cleanupAdmissionPending.Store(false)
			return
		}
		// A reachable worker may still be registering a timed-out Create.
		// Fence that version before releasing the durable assignment.
		if errors.Is(err, merr.ErrImportSysFailed) {
			t.dropAndReset(cluster, "")
		} else {
			t.resetLostAttempt("", true)
		}
		return
	}

	// Handle task execution failure (resp is guaranteed non-nil here)
	if resp.GetState() == datapb.CopySegmentTaskState_CopySegmentTaskFailed {
		t.cleanupAdmissionPending.Store(false)
		job := t.CopyMeta.GetJob(t.Ctx, t.GetJobId())
		reason := resp.GetReason()
		if job != nil && job.GetExternal() {
			reason = snapshotstorage.RedactExternalErrorText(reason, job.GetExternalSpec())
		}
		// Older workers report only a reason string. Without a typed permanent
		// error, keep the durable Restore obligation and retry conservatively.
		if isForwardRetryRestore(job) && !IsPermanentSnapshotError(merr.Error(resp.GetFailureStatus())) {
			t.retryFailedCopy(cluster, reason)
			return
		}
		t.markTaskAndJobFailed(reason)
		return
	}

	if resp.GetState() != datapb.CopySegmentTaskState_CopySegmentTaskCompleted {
		// A recovered failed task still owns cleanup tracking while its worker
		// is running. Keep polling until completion or confirmed worker loss.
		return
	}

	// Sync task state and binlog info
	t.cleanupAdmissionPending.Store(true)
	err = SyncCopySegmentTask(t.Ctx, t, resp, t.CopyMeta, t.Meta, t.indexMeta)
	if err != nil {
		if isForwardRetryRestore(t.CopyMeta.GetJob(t.Ctx, t.GetJobId())) && !IsPermanentSnapshotError(err) {
			// The same completed response is replayable. Keep its worker and
			// cleanup plan until every metadata write and task completion save succeeds.
			mlog.Warn(t.Ctx, "retrying completed copy metadata installation", mlog.FieldTaskID(t.GetTaskId()), mlog.Err(err))
			return
		}
		if !t.GetCleanupRequired() {
			// Admission failed before cleanup intent was durable. Retry the
			// completed result; marking Failed here would lose its cleanup plan.
			mlog.Warn(t.Ctx, "retry completed copy after cleanup intent persistence failure", mlog.FieldTaskID(t.GetTaskId()), mlog.Err(err))
			return
		}
		t.cleanupAdmissionPending.Store(false)
		t.markTaskAndJobFailed(fmt.Sprintf("failed to sync segment metadata: %v", err))
		return
	}
	t.cleanupAdmissionPending.Store(false)

	mlog.Info(t.Ctx, "query copy segment task",
		WrapCopySegmentTaskLog(t, mlog.String("respState", resp.GetState().String()),
			mlog.String("reason", resp.GetReason()))...)
}

// The group is durable only after all copy artifacts and index metadata were
// accepted. Recovering it must not re-copy files when worker/task state is lost.
func (t *Task) resumeCopyPublication() bool {
	if t.Meta == nil || t.CopyMeta == nil {
		return false
	}
	g := t.Meta.ProducerChangeGroup(model.SegmentChangeSourceCopySegment, t.GetTaskId(), "")
	if g == nil {
		return false
	}
	if g.State == model.SegmentChangeStateFailed || g.State == model.SegmentChangeStateAborted {
		t.markTaskAndJobFailed(g.FailReason)
		return true
	}
	t.indexMeta.WakeManifestIndexBackfill()
	if err := t.CopyMeta.UpdateTask(t.Ctx, t.GetTaskId(), UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskCompleted), UpdateCopyTaskCleanup(false)); err != nil {
		mlog.Warn(t.Ctx, "cannot resume copy publication", mlog.FieldTaskID(t.GetTaskId()), mlog.Err(err))
		return true
	}
	t.cleanupAdmissionPending.Store(false)
	return true
}

// ===========================================================================================
// Task Lifecycle: Cleanup on DataNode
// ===========================================================================================

// DropTaskOnWorker removes task resources from the DataNode.
//
// Process flow:
//  1. Send DropCopySegment RPC to assigned DataNode
//  2. DataNode cleans up task state and temporary files
//  3. Log success or failure
//
// When called:
// - After task completes successfully (cleanup)
// - After task fails and is marked for deletion (cleanup)
// - During garbage collection of old tasks
//
// Error handling:
// - Keep the assignment on transient errors so the checker can retry teardown.
func (t *Task) DropTaskOnWorker(cluster session.Cluster) {
	t.attemptMu.Lock()
	defer t.attemptMu.Unlock()
	nodeID := t.GetNodeId()
	if nodeID == meta.NullNodeID {
		return
	}
	err := t.dropAttempt(cluster)
	if err != nil && !isCopyTaskLostOnWorker(err) {
		mlog.Warn(t.Ctx, "failed to drop copy segment task on datanode",
			WrapCopySegmentTaskLog(t, mlog.FieldNodeID(nodeID), mlog.Err(err))...)
		return
	}
	if err := t.CopyMeta.UpdateTask(t.Ctx, t.GetTaskId(), UpdateCopyTaskNodeID(meta.NullNodeID)); err != nil {
		mlog.Warn(t.Ctx, "failed to clear copy worker assignment", mlog.FieldTaskID(t.GetTaskId()), mlog.Err(err))
		return
	}
	t.cleanupAdmissionPending.Store(false)
	mlog.Info(t.Ctx, "drop copy segment task on datanode done",
		WrapCopySegmentTaskLog(t, mlog.FieldNodeID(nodeID))...)
}

// ===========================================================================================
// Helper Functions
// ===========================================================================================

// prepareCopyCleanup records only coordinator-derived task-owned directories.
// No worker-supplied directory is ever promoted into a deletion prefix.
func (t *Task) PrepareCopyCleanup(ctx context.Context, req *datapb.CopySegmentRequest) error {
	var prefixes []string
	indexPrefixes := make(map[string]bool)
	var operators []meta.UpdateOperator
	for i, target := range req.GetTargets() {
		source := req.GetSources()[i]
		root := req.GetStorageConfig().GetRootPath()
		base := path.Join(root, common.SegmentInsertLogPath, fmt.Sprint(target.GetCollectionId()), fmt.Sprint(target.GetPartitionId()), fmt.Sprint(target.GetSegmentId()))
		for _, logType := range []string{common.SegmentInsertLogPath, common.SegmentStatslogPath, common.SegmentDeltaLogPath, common.SegmentBm25LogPath} {
			prefixes = append(prefixes, path.Join(root, logType, fmt.Sprint(target.GetCollectionId()), fmt.Sprint(target.GetPartitionId()), fmt.Sprint(target.GetSegmentId()))+"/")
		}
		// An Importing placeholder needs a base even if validation later refuses
		// the worker's first manifest. GC can then reclaim it after worker loss.
		if source.GetStorageVersion() >= storage.StorageV3 {
			segmentID := target.GetSegmentId()
			operators = append(operators, func(pack *meta.UpdateSegmentPack) bool {
				segment := pack.Get(segmentID)
				if segment == nil || segment.GetState() != commonpb.SegmentState_Importing || segment.GetManifestPath() != "" {
					return false
				}
				segment.ManifestPath = packed.MarshalManifestPath(base, 0)
				return true
			})
		}
		for _, info := range source.GetIndexFiles() {
			buildID := target.GetNewBuildIds()[info.GetBuildID()]
			if buildID <= 0 {
				return merr.WrapErrServiceInternalMsg("missing allocated copy build ID for %d", info.GetBuildID())
			}
			pathVersion := info.GetIndexStorePathVersion()
			if target.IndexStorePathVersion != nil {
				pathVersion = target.GetIndexStorePathVersion()
			}
			builder := metautil.NewIndexPathBuilder(root, pathVersion, target.GetCollectionId(), target.GetPartitionId(), target.GetSegmentId(), buildID, info.GetIndexVersion())
			prefix := builder.BuildPrefix() + "/"
			indexPrefixes[prefix] = true
			prefixes = append(prefixes, prefix)
		}
	}
	t.attemptIndexPrefixes = indexPrefixes
	if len(prefixes) == 0 {
		return nil
	}
	if err := t.pruneAbandonedIndexes(ctx, req.GetStorageConfig().GetRootPath()); err != nil {
		return err
	}
	if err := t.CopyMeta.UpdateTask(ctx, t.GetTaskId(), appendCopyTaskCleanupPrefixes(prefixes)); err != nil {
		return err
	}
	return t.Meta.UpdateSegmentsInfo(ctx, operators...)
}

// Completion or confirmed worker loss admits cleanup; ordinary GC's retirement of
// every target makes deletion safe. Skip active publication and retry next pass.
func CleanupRejectedCopy(ctx context.Context, task CopySegmentTask, mt *meta.Meta, copyMeta CopySegmentMeta) error {
	locks := mt.CopyResultLock()
	if !locks.TryLock(task.GetTaskId()) {
		return nil
	}
	defer locks.Unlock(task.GetTaskId())
	if task.GetState() != datapb.CopySegmentTaskState_CopySegmentTaskFailed || !task.GetCleanupRequired() {
		return nil
	}
	if group := mt.ProducerChangeGroup(model.SegmentChangeSourceCopySegment, task.GetTaskId(), ""); group != nil {
		if group.State == model.SegmentChangeStateCommitted {
			return copyMeta.UpdateTask(ctx, task.GetTaskId(), UpdateCopyTaskCleanup(false))
		}
		if err := mt.AbortProducerChange(ctx, group, "copy task rejected"); err != nil {
			return err
		}
	}
	for _, mapping := range task.GetIdMappings() {
		segment := mt.GetSegment(ctx, mapping.GetTargetSegmentId())
		if segment != nil {
			// A result can have published some targets before a later save fails.
			// Ordinary segment GC owns snapshot, loaded-reader, pause and retention
			// checks. Its final metadata removal authorizes leftover-prefix cleanup.
			return nil
		}
	}
	if mt.ChunkManager == nil {
		return merr.WrapErrServiceUnavailableMsg("copy cleanup storage is unavailable")
	}
	for _, prefix := range task.GetCleanupPrefixes() {
		if err := mt.ChunkManager.RemoveWithPrefix(ctx, prefix); err != nil {
			// Local walks report ENOENT for unused stats/delta/BM25 directories.
			// Only absence of the prefix itself is a no-op; partial walk failures retry.
			if IsAbsentLocalPrefix(mt.ChunkManager, prefix, err) {
				continue
			}
			return merr.Wrap(err, "cleanup rejected copy")
		}
	}
	return copyMeta.UpdateTask(ctx, task.GetTaskId(), UpdateCopyTaskCleanup(false))
}

// Only absence of the walked root proves there is no cleanup work. A missing
// descendant can instead be a partial walk failure and must retain the retry.
func IsAbsentLocalPrefix(cm storage.ChunkManager, prefix string, err error) bool {
	var pathErr *fs.PathError
	_, local := cm.(*storage.LocalChunkManager)
	return local && errors.Is(err, fs.ErrNotExist) && errors.As(err, &pathErr) && pathErr.Path == path.Clean(prefix)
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

// ===========================================================================================
// Request Assembly: Build CopySegmentRequest from Snapshot Data
// ===========================================================================================

// AssembleCopySegmentRequest builds the request for DataNode copy segment operation.
//
// Process flow:
//  1. Read complete snapshot data from S3 (contains source segment descriptions)
//  2. Build source segment lookup map for efficient retrieval
//  3. For each ID mapping in the Task:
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
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if job == nil {
		return nil, merr.WrapErrServiceInternalMsg(
			"copy segment job %d not found while assembling task %d",
			t.GetJobId(),
			t.GetTaskId(),
		)
	}

	loadCtx := ctx
	if t.nonBlockingSnapshotLoad.Load() {
		loadCtx = withNonBlockingSnapshotLoad(ctx)
	}
	snapshotData, inlineSegments, foreignConfig, err := loadCopySnapshotWithSegments(loadCtx, job, t.SnapshotMeta, t.Meta.ReadManifestIndexesWithIO, t.Meta.ReadManifestSnapshotMetaWithIO)
	if err != nil {
		return nil, err
	}
	storageConfig := meta.CreateStorageConfig()
	sourceRootPath := ""
	if job.GetExternal() {
		// DataNode uses SourceRootPath both to detect a foreign source bucket and
		// to rebase source object keys into the target storage root.
		sourceRootPath, err = DeriveSnapshotSourceRootURI(job.GetSnapshotS3Location(), snapshotData.Layout)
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

	writeIndexesToManifest, _ := taskIndexWriteToManifest(task)
	targetIndexes := buildCopySegmentTargetIndexes(t.Meta, t.indexMeta, job.GetCollectionId(), writeIndexesToManifest)

	// Resolve the immutable source descriptions first, then prefetch only the
	// manifest index sections the snapshot cannot answer on its own. The FFI
	// calls are independent across segments, but build-ID allocation and request
	// assembly below stay ordered so parallel I/O cannot change the request.
	var targetCollection *meta.CollectionInfo
	if t.Meta != nil && t.Meta.MetaStore != nil {
		targetCollection = t.Meta.GetCollection(job.GetCollectionId())
	}
	preparedSources := make([]*datapb.CopySegmentSource, len(idMappings))
	manifestMeta := make([]packed.ManifestSnapshotMeta, len(idMappings))
	readPaths := make([]string, len(idMappings))
	manifestReadMappings := make([]int, 0, len(idMappings))
	anyRecomputeStats := false
	needsStats := func(segmentID int64) bool {
		meta := inlineSegments[segmentID]
		return len(meta.GetTextIndexBuildIds()) > 0 || len(meta.GetJsonKeyIndexBuildIds()) > 0
	}
	for i, mapping := range idMappings {
		sourceSegID := mapping.GetSourceSegmentId()
		sourceSegDesc, ok := sourceSegmentMap[sourceSegID]
		if !ok {
			return nil, merr.WrapErrDataIntegrityMsg("source segment %d not found in snapshot %s", sourceSegID, job.GetSnapshotName())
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
		source := &datapb.CopySegmentSource{
			CollectionId:         snapshotData.SnapshotInfo.GetCollectionId(),
			PartitionId:          sourceSegDesc.GetPartitionId(),
			SegmentId:            sourceSegDesc.GetSegmentId(),
			InsertBinlogs:        sourceSegDesc.GetBinlogs(),
			StatsBinlogs:         sourceSegDesc.GetStatslogs(),
			DeltaBinlogs:         sourceSegDesc.GetDeltalogs(),
			IndexFiles:           sourceSegDesc.GetIndexFiles(),
			Bm25Binlogs:          sourceSegDesc.GetBm25Statslogs(),
			TextIndexFiles:       sourceSegDesc.GetTextIndexFiles(),
			JsonKeyIndexFiles:    sourceSegDesc.GetJsonKeyIndexFiles(),
			ManifestPath:         sourceSegDesc.GetManifestPath(),
			StorageVersion:       sourceSegDesc.GetStorageVersion(),
			IsExternalCollection: isExternalCollection,
			SourceRootPath:       sourceRootPath,
			NumOfRows:            sourceSegDesc.GetNumOfRows(),
			ManifestHasIndex:     cloneOptionalBool(sourceSegDesc.ManifestHasIndex),
			RecomputeStats:       recomputeStats,
		}
		preparedSources[i] = source

		// Legacy external exports copied only indexes explicitly listed in Avro.
		// Inline exports also copy live index files from the pinned manifest unless
		// IndexFilesFromManifest already resolved deferred manifest indexes by BuildIDs.
		needIndexes := !snapshotData.IndexFilesFromManifest && len(source.IndexFiles) == 0 && (source.ManifestHasIndex == nil || source.GetManifestHasIndex()) &&
			(!job.GetExternal() || inlineSegments[sourceSegID] != nil)
		needStats := needsStats(sourceSegID)
		if needStats {
			if cached, ok := snapshotData.ResolvedManifestStats[sourceSegID]; ok {
				manifestMeta[i] = cached
				needStats = false
			}
		}
		if (needIndexes || needStats) && source.GetStorageVersion() >= storage.StorageV3 && source.GetManifestPath() != "" {
			manifestReadMappings = append(manifestReadMappings, i)
		}
	}

	manifestConfig := storageConfig
	if job.GetExternal() {
		manifestConfig = foreignConfig
	}
	if len(manifestReadMappings) > 0 {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if job.GetExternal() && manifestConfig == nil {
			return nil, merr.WrapErrServiceInternalMsg("external restore job %d has no source storage config", job.GetJobId())
		}
		io := packed.NewManifestIOContext(min(len(manifestReadMappings), meta.SegmentIndexManifestReadConcurrency()))
		err := meta.RunManifestBatch(ctx, len(manifestReadMappings), func(ctx context.Context, i int, complete func(error)) error {
			mappingIndex := manifestReadMappings[i]
			source := preparedSources[mappingIndex]
			readPath, err := snapshotstorage.SnapshotManifestReadPath(source.GetManifestPath(), foreignConfig)
			if err != nil {
				return err
			}
			readPaths[mappingIndex] = readPath
			onRead := func(inventory packed.ManifestSnapshotMeta, err error) {
				manifestMeta[mappingIndex] = inventory
				complete(merr.Wrapf(err, "load snapshot manifest for segment %d", source.GetSegmentId()))
			}
			if needsStats(source.GetSegmentId()) {
				return t.Meta.SubmitManifestSnapshotMetaRead(ctx, io, readPath, manifestConfig, onRead)
			}
			return t.Meta.SubmitManifestIndexRead(ctx, io, readPath, manifestConfig, func(entries []packed.ManifestIndexInfo, err error) {
				onRead(packed.ManifestSnapshotMeta{Indexes: entries}, err)
			})
		})
		io.Close()
		if err != nil {
			return nil, err
		}
	}

	var liveIndexes map[int64]*indexpb.IndexInfo
	for i, mapping := range idMappings {
		sourceSegID := mapping.GetSourceSegmentId()
		targetSegID := mapping.GetTargetSegmentId()
		partitionID := mapping.GetPartitionId()

		source := preparedSources[i]
		// WHICH INDEX FILES TO COPY: the snapshot's own index metadata wins.
		// SegmentDescription.IndexFiles is the snapshot's capture of the etcd
		// SegmentIndex records, so a segment that has them - including every
		// segment predating manifest index publication - is served entirely from
		// there and the manifest is never consulted for this question.
		snapshotCarriesIndexFiles := len(source.GetIndexFiles()) > 0

		// If the snapshot predates manifest-only finished records, IndexFiles is
		// already complete and no manifest read is needed. Otherwise, supplement
		// it from the source manifest. After the copy the worker either uses the
		// captured marker as proof of an empty index section or enumerates and
		// retracts inherited entries itself; DataCoord does not need to ship a
		// second advisory list of the same IDs.
		if !snapshotData.IndexFilesFromManifest && !snapshotCarriesIndexFiles && (source.ManifestHasIndex == nil || source.GetManifestHasIndex()) {
			if liveIndexes == nil {
				liveIndexes = snapshotformat.LiveSnapshotIndexes(sourceSchema, snapshotData.Indexes)
			}
			if inlineSegments[sourceSegID] != nil {
				files, err := snapshotformat.SelectManifestIndexFiles(manifestConfig.GetRootPath(), readPaths[i],
					source.GetCollectionId(), sourceSegmentMap[sourceSegID], manifestMeta[i].Indexes, liveIndexes, nil)
				if err != nil {
					return nil, err
				}
				source.IndexFiles = files
			} else {
				// Legacy Avro snapshots can still reference build-rooted indexes.
				for _, manifestIndex := range manifestMeta[i].Indexes {
					if liveIndexes[manifestIndex.IndexID] == nil {
						continue
					}
					info, ok := meta.ManifestIndexFilePathInfoForSegment(manifestConfig.GetRootPath(), &datapb.SegmentInfo{
						ID: source.GetSegmentId(), CollectionID: source.GetCollectionId(), PartitionID: source.GetPartitionId(),
						ManifestPath: readPaths[i],
					}, manifestIndex)
					if !ok {
						return nil, merr.WrapErrDataIntegrityMsg("invalid source index metadata in manifest for segment %d", source.GetSegmentId())
					}
					source.IndexFiles = append(source.IndexFiles, info)
				}
			}
		}
		// The target index definition remains live. Its inspector can build a
		// native element-domain index from the restored data. The copy result
		// cannot represent the legacy row-domain marker.
		source.IndexFiles = lo.Filter(source.GetIndexFiles(), func(index *indexpb.IndexFilePathInfo, _ int) bool {
			return !hasLegacyRowDomain(index)
		})
		if needsStats(sourceSegID) {
			if err := resolveSnapshotStats(source, manifestMeta[i]); err != nil {
				return nil, err
			}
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
		for _, indexFile := range source.GetIndexFiles() {
			if err := allocNewBuildID(indexFile.GetBuildID()); err != nil {
				return nil, err
			}
		}
		for _, textIndex := range source.GetTextIndexFiles() {
			if textIndex.GetBuildID() != 0 {
				if err := allocNewBuildID(textIndex.GetBuildID()); err != nil {
					return nil, err
				}
			}
		}
		for _, jsonKeyIndex := range source.GetJsonKeyIndexFiles() {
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
		if version, known := task.GetIndexStorePathVersion(); known && source.GetStorageVersion() == storage.StorageV3 {
			target.IndexStorePathVersion = version.Enum()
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
		TargetIndexes: targetIndexes,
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

func hasLegacyRowDomain(index *indexpb.IndexFilePathInfo) bool {
	return slices.ContainsFunc(index.GetIndexParams(), func(param *commonpb.KeyValuePair) bool {
		return param.GetKey() == common.LegacyRowDomainKey && param.GetValue() == "true"
	})
}

// The snapshot selects fields and owns their catalog build IDs. A prior restore
// may have assigned new IDs while keeping the original native stats metadata.
func resolveSnapshotStats(source *datapb.CopySegmentSource, inventory packed.ManifestSnapshotMeta) error {
	segment := &datapb.SegmentDescription{
		SegmentId: source.GetSegmentId(), TextIndexFiles: source.GetTextIndexFiles(), JsonKeyIndexFiles: source.GetJsonKeyIndexFiles(),
	}
	if err := snapshotformat.PopulateInlineSegmentManifestStats(segment, inventory.TextIndexStats, inventory.JSONKeyStats); err != nil {
		return err
	}
	source.TextIndexFiles, source.JsonKeyIndexFiles = segment.TextIndexFiles, segment.JsonKeyIndexFiles
	return nil
}

// DeriveSnapshotSourceRootURI resolves the file root used during preflight and dispatch.
func DeriveSnapshotSourceRootURI(snapshotS3Location string, layout datapb.SnapshotLayout) (string, error) {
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

// ===========================================================================================
// Result Synchronization: Update Segment Metadata from DataNode Response
// ===========================================================================================

// SyncCopySegmentTask synchronizes task results from DataNode to DataCoord metadata.
//
// Process flow (on successful completion):
//  1. For each segment result from DataNode:
//     a. Compress binlog paths and fill logID
//     b. Update segment binlogs (insert/stats/delta/BM25)
//     c. Sync vector/scalar indexes to indexMeta
//     d. Sync text indexes to segment metadata
//     e. Sync JSON key indexes to segment metadata
//     f. Publish the manifest and mark the segment Flushed; collection restores
//     retain import protection until delete materialization completes.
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
//   - error on failure (permanent errors terminate durable Restore jobs)
//
// Why sync multiple index types:
// - Vector/scalar indexes: Traditional dense/sparse vector and scalar indexes
// - Text indexes: Full-text search indexes for VARCHAR fields
// - JSON key indexes: Indexes on JSON field keys
// - All must be copied and registered for query functionality
//
// Error handling:
// - Durable Restore jobs retain completed responses across transient failures.
// - Permanent result errors mark the task/job failed for manual intervention.
// - Legacy restore-into-existing-target jobs retain their fail-fast behavior.
func SyncCopySegmentTask(ctx context.Context, task CopySegmentTask, resp *datapb.QueryCopySegmentResponse, copyMeta CopySegmentMeta, mt *meta.Meta, indexMeta *index.IndexMeta) error {
	staging := Params.DataCoordCfg.SegmentChangeEnabled.GetAsBool()
	if job := copyMeta.GetJob(ctx, task.GetJobId()); job != nil && job.(*Job).GetCreatesCollection() {
		// Restore keeps all targets importing until its L0 delete materialization
		// completes. Publishing a group earlier would bypass that barrier.
		staging = false
	}

	// Update task state based on response
	switch resp.GetState() {
	case datapb.CopySegmentTaskState_CopySegmentTaskCompleted:
		locks := mt.CopyResultLock()
		if !locks.TryLock(task.GetTaskId()) {
			// Another publication or cleanup owns this task. Let the scheduler
			// observe its outcome on the next poll without waiting on deletion.
			return nil
		}
		taskID := task.GetTaskId()
		wakeBackfill := false
		defer func() {
			locks.Unlock(taskID)
			if wakeBackfill {
				indexMeta.WakeManifestIndexBackfill()
			}
		}()
		current := copyMeta.GetTask(ctx, task.GetTaskId())
		if current != nil {
			task = current
		}
		// Target finalization precedes both group staging and task completion.
		// Compare known values before either fast path or cleanup admission.
		results := make([]*datapb.CopySegmentResult, 0, len(resp.GetSegmentResults()))
		for _, result := range resp.GetSegmentResults() {
			segment := mt.GetSegment(ctx, result.GetSegmentId())
			if !copySegmentResultInstalled(segment) {
				results = append(results, result)
			}
		}
		if current != nil && current.GetState() == datapb.CopySegmentTaskState_CopySegmentTaskCompleted {
			return nil
		}
		if group := mt.ProducerChangeGroup(model.SegmentChangeSourceCopySegment, task.GetTaskId(), ""); group != nil {
			if group.State == model.SegmentChangeStateFailed || group.State == model.SegmentChangeStateAborted {
				return failCopySegmentSync(ctx, task, copyMeta, merr.WrapErrDataIntegrityMsg("copy publication group %d failed: %s", group.GroupID, group.FailReason))
			}
			wakeBackfill = true
			return copyMeta.UpdateTask(ctx, task.GetTaskId(), UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskCompleted), UpdateCopyTaskCleanup(false))
		}
		// Even a late result rejected below owns files that need durable cleanup.
		// Re-arming an already cleaned task is safe because prefix deletion is idempotent.
		if err := copyMeta.UpdateTask(ctx, task.GetTaskId(), UpdateCopyTaskCleanup(true)); err != nil {
			return err
		}
		// A failed task may already have lost its files to GC, including
		// a legacy task whose durable record has no cleanup plan.
		if task.GetState() == datapb.CopySegmentTaskState_CopySegmentTaskFailed {
			return merr.WrapErrServiceInternalMsg("cannot publish a failed copy task")
		}
		if err := validateV0CopyDestinations(task, resp.GetSegmentResults(), mt); err != nil {
			return failCopySegmentSync(ctx, task, copyMeta, err)
		}
		expected := make(map[int64]bool, len(task.GetIdMappings()))
		for _, mapping := range task.GetIdMappings() {
			expected[mapping.GetTargetSegmentId()] = true
		}
		for _, result := range resp.GetSegmentResults() {
			if !expected[result.GetSegmentId()] {
				return failCopySegmentSync(ctx, task, copyMeta, merr.WrapErrDataIntegrityMsg("copy task %d returned an unexpected/duplicate target %d", task.GetTaskId(), result.GetSegmentId()))
			}
			delete(expected, result.GetSegmentId())
		}
		if len(expected) > 0 {
			return failCopySegmentSync(ctx, task, copyMeta, merr.WrapErrDataIntegrityMsg("copy task %d omitted %d target results", task.GetTaskId(), len(expected)))
		}
		verified := make([]map[int64]int64, len(results))
		io := packed.NewManifestIOContext(min(max(1, len(results)), meta.SegmentIndexManifestReadConcurrency()))
		err := meta.RunManifestBatch(ctx, len(results), func(ctx context.Context, i int, complete func(error)) error {
			return submitCopiedManifestIndexOwnership(ctx, io, results[i], task, mt, indexMeta, func(builds map[int64]int64, err error) {
				verified[i] = builds
				complete(err)
			})
		})
		io.Close()
		if err != nil {
			return failCopySegmentSync(ctx, task, copyMeta, err)
		}
		for i, result := range results {
			if err := validateCopiedManifestIndexPlacement(result, task, mt, indexMeta, verified[i]); err != nil {
				return failCopySegmentSync(ctx, task, copyMeta, err)
			}
		}
		for i, result := range results {
			segment := mt.GetSegment(ctx, result.GetSegmentId())
			if segment == nil {
				return failCopySegmentSync(ctx, task, copyMeta, merr.WrapErrSegmentNotFound(result.GetSegmentId()))
			}
			stageMember := staging && segment.GetLevel() != datapb.SegmentLevel_L0
			if err := installCopySegmentResult(ctx, result, task, copyMeta, mt, indexMeta, verified[i], stageMember); err != nil {
				return err
			}
		}
		if staging {
			ids := make([]int64, 0, len(resp.GetSegmentResults()))
			for _, result := range resp.GetSegmentResults() {
				if segment := mt.GetSegment(ctx, result.GetSegmentId()); segment != nil && segment.GetLevel() != datapb.SegmentLevel_L0 {
					ids = append(ids, result.GetSegmentId())
				}
			}
			if len(ids) > 0 {
				_, _, err := mt.StageAdmittedChange(ctx, &model.SegmentChangeGroup{
					GroupID: task.GetTaskId(), SourceJobID: task.GetTaskId(),
					Source: model.SegmentChangeSourceCopySegment, CollectionID: task.GetCollectionId(), NewSegmentIDs: ids, PreserveMemberTimestamps: true,
				}, true)
				if err != nil {
					return err
				}
				// Staging durably clears IsImporting. Earlier wakes can
				// have been consumed while the targets were still importing.
				wakeBackfill = true
			}
		}

		// Mark task as completed and record copying duration
		completeTs := uint64(time.Now().UnixNano())
		copyingDuration := task.GetTR().RecordSpan()
		metrics.CopySegmentTaskLatency.WithLabelValues(metrics.Executing).Observe(float64(copyingDuration.Milliseconds()))
		// Record total latency (from task creation to completion)
		totalDuration := task.GetTR().ElapseSpan()
		metrics.CopySegmentTaskLatency.WithLabelValues(metrics.Done).Observe(float64(totalDuration.Milliseconds()))
		mlog.Info(context.TODO(), "copy segment task completed",
			WrapCopySegmentTaskLog(task,
				mlog.Duration("taskTimeCost/copying", copyingDuration),
				mlog.Duration("taskTimeCost/total", totalDuration))...)

		return copyMeta.UpdateTask(ctx, task.GetTaskId(),
			UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskCompleted),
			UpdateCopyTaskCleanup(false),
			UpdateCopyTaskCompleteTs(completeTs))

	case datapb.CopySegmentTaskState_CopySegmentTaskFailed:
		return copyMeta.UpdateTask(ctx, task.GetTaskId(),
			UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskFailed),
			UpdateCopyTaskReason(resp.GetReason()))
	}
	return nil
}

func validateV0CopyDestinations(task CopySegmentTask, results []*datapb.CopySegmentResult, mt *meta.Meta) error {
	// A pre-upgrade InProgress assignment has no saved directories. V0 GC
	// protects those copies by target partition and segment until handoff.
	prefixes := task.GetCleanupPrefixes()
	if len(prefixes) == 0 {
		return nil
	}
	root := storage.PersistentStorageRootPath(Params)
	if mt.ChunkManager != nil {
		root = mt.ChunkManager.RootPath()
	}
	planned := make(map[string]struct{}, len(prefixes))
	for _, prefix := range prefixes {
		planned[prefix] = struct{}{}
	}
	partitions := make(map[int64]int64, len(task.GetIdMappings()))
	for _, mapping := range task.GetIdMappings() {
		partitions[mapping.GetTargetSegmentId()] = mapping.GetPartitionId()
	}
	for _, result := range results {
		segmentID := result.GetSegmentId()
		partitionID, mapped := partitions[segmentID]
		for _, info := range result.GetIndexInfos() {
			layout := info.GetIndexStorePathVersion()
			if layout != indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_BUILD_ROOTED || len(info.GetIndexFilePaths()) == 0 {
				continue
			}
			// The worker returns file keys. Reconstruct the same directory
			// the catalog row will use, including the target and index version.
			builder := metautil.NewIndexPathBuilder(root, layout, task.GetCollectionId(), partitionID, segmentID, info.GetBuildId(), info.GetVersion())
			prefix := builder.BuildPrefix() + "/"
			if _, reserved := planned[prefix]; !mapped || !reserved {
				return merr.WrapErrDataIntegrityMsg("copy task %d returned unplanned V0 index destination %s", task.GetTaskId(), prefix)
			}
			for _, key := range info.GetIndexFilePaths() {
				if !strings.HasPrefix(builder.BuildFilePath(key), prefix) {
					return merr.WrapErrDataIntegrityMsg("copy task %d returned V0 index file key %q outside %s", task.GetTaskId(), key, prefix)
				}
			}
		}
	}
	return nil
}

// copySegmentResultInstalled uses the target's durable finalization state rather
// than the task state, which is persisted only after all targets finish.
// Collection restore retains IsImporting until delete materialization completes.
func copySegmentResultInstalled(segment *meta.SegmentInfo) bool {
	return segment != nil && segment.GetState() == commonpb.SegmentState_Flushed
}

func sanitizeWorkerV3Stats(raw *datapb.Statistics, numOfRows int64) *datapb.Statistics {
	stats := clonePortableStats(raw)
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
	stats.UpdateNumRows = min(max(0, stats.UpdateNumRows), math.MaxInt64-stats.DeleteNumRows)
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
	dst.UpdateNumRows = min(max(dst.GetUpdateNumRows(), a.GetUpdateNumRows(), b.GetUpdateNumRows()), math.MaxInt64-dst.DeleteNumRows)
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
// cloned via clonePortableStats).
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

func installCopySegmentResult(ctx context.Context, result *datapb.CopySegmentResult, task CopySegmentTask,
	copyMeta CopySegmentMeta, mt *meta.Meta, indexMeta *index.IndexMeta, publishedBuilds map[int64]int64, staging bool,
) error {
	var manifestUpdates []*meta.SegmentInfo
	defer func() { mt.NotifyQueryViewSegmentUpdates(ctx, manifestUpdates) }()
	locks := mt.GetSegmentManifestLocks()
	locks.Lock(result.GetSegmentId())
	defer locks.Unlock(result.GetSegmentId())
	segment := mt.GetSegment(ctx, result.GetSegmentId())
	if copySegmentResultInstalled(segment) {
		return nil
	}
	if !meta.IsSegmentHealthy(segment) {
		return failCopySegmentSync(ctx, task, copyMeta, merr.WrapErrSegmentNotFound(result.GetSegmentId()))
	}
	// Update binlog info and segment state to Flushed
	// For StorageV3+ segments, also update manifest_path
	op1 := meta.UpdateBinlogsOperator(result.GetSegmentId(), result.GetBinlogs(),
		result.GetStatslogs(), result.GetDeltalogs(), result.GetBm25Logs())
	op2 := meta.UpdateStatusOperator(result.GetSegmentId(), commonpb.SegmentState_Flushed)
	op3 := meta.UpdateIsImporting(result.GetSegmentId(), false)
	if staging {
		op3 = meta.UpdateIsImporting(result.GetSegmentId(), true)
	}
	if job := copyMeta.GetJob(ctx, task.GetJobId()); job != nil && job.(*Job).GetCreatesCollection() {
		op3 = meta.UpdateIsImporting(result.GetSegmentId(), true)
	}
	var fallbackSchema *schemapb.CollectionSchema
	if mt.MetaStore != nil {
		if coll := mt.GetCollection(segment.GetCollectionID()); coll != nil {
			fallbackSchema = coll.Schema
		}
	}
	opBinlogs := func(pack *meta.UpdateSegmentPack) bool {
		current := pack.Peek(result.GetSegmentId())
		var preserved *datapb.Statistics
		if current.GetStorageVersion() >= storage.StorageV3 && snapshotstorage.HasNonEmptySegmentStats(current.GetStats()) {
			preserved = clonePortableStats(current.GetStats())
		}
		changed := op1(pack)
		seg := pack.Get(result.GetSegmentId())
		if applyInstalledV3Stats(seg, preserved, result, fallbackSchema) {
			return true
		}
		return changed
	}
	operators := []meta.UpdateOperator{func(pack *meta.UpdateSegmentPack) bool {
		// Recheck under the segment writer lock: segment retirement and external manifest
		// adoption can bypass the manifest lock while indexes are installed.
		current := pack.Peek(result.GetSegmentId())
		if !meta.IsSegmentHealthy(current) {
			return pack.Fail(merr.WrapErrSegmentNotFound(result.GetSegmentId()))
		}
		if current.GetManifestPath() != segment.GetManifestPath() {
			return pack.Fail(meta.StaleSegmentManifestError(result.GetSegmentId(), segment.GetManifestPath(), current.GetManifestPath()))
		}
		return false
	}, opBinlogs, op2, op3}
	// A copy target is a freshly created, exclusively owned segment and the
	// worker returns a complete manifest pointer - including the copied
	// index entries, which it re-derives rather than inheriting from the
	// source manifest. First-time publication is therefore set inline via
	// UpdateManifest while holding the segment manifest lock. Migration and
	// GC cannot observe a partially installed target, and no second revision
	// is needed to correct what the worker already published.
	//
	// "Re-derives" is verified, not assumed: an old DataNode silently
	// skips the republication (the result carries no acknowledgement and
	// the cluster RPC has no version gate), so the pointer is read back
	// and rejected before publication if it still carries foreign entries.
	if manifestPath := result.GetManifestPath(); manifestPath != "" {
		operators = append(operators, meta.UpdateManifest(result.GetSegmentId(), manifestPath))
		if len(publishedBuilds) > 0 {
			// The worker-created manifest is adopted outside
			// CommitSegmentManifest, so publish its recovery
			// marker in the same segment transaction as the pointer.
			operators = append(operators, meta.UpdateManifestHasIndex(result.GetSegmentId()))
		}
	}
	if err := validateCopiedManifestIndexPlacement(result, task, mt, indexMeta, publishedBuilds); err != nil {
		return failCopySegmentSync(ctx, task, copyMeta, err)
	}

	// Sync vector/scalar indexes
	var summaries []*datapb.SegmentIndexSummary
	writeToManifest, known := task.GetIndexWriteToManifest()
	summaryMode := segment.GetStorageVersion() == storage.StorageV3 &&
		((known && writeToManifest) || len(publishedBuilds) != 0)
	var summaryTarget *[]*datapb.SegmentIndexSummary
	if summaryMode {
		summaryTarget = &summaries
	}
	if err := syncVectorScalarIndexesWithSummary(ctx, result, task, mt, indexMeta, copyMeta, publishedBuilds, summaryTarget); err != nil {
		return err
	}
	if summaryMode {
		operators = append(operators, meta.UpdateIndexSummaries(result.GetSegmentId(), summaries))
	}

	// Sync text indexes
	if err := syncTextIndexes(ctx, result, task, mt, copyMeta); err != nil {
		return err
	}

	// Sync JSON key indexes
	if err := syncJSONKeyIndexes(ctx, result, task, mt, copyMeta); err != nil {
		return err
	}
	// Publish the manifest and Flushed state only after every index is
	// installed. This durable transition is the per-target replay
	// fence, even if persisting the task's Completed state later fails.
	var err error
	manifestUpdates, err = mt.UpdateSegmentsInfoWithoutNotify(ctx, operators...)
	if err != nil {
		return failCopySegmentSync(ctx, task, copyMeta, err)
	}
	if summaryMode {
		if published := mt.GetSegment(ctx, result.GetSegmentId()); published != nil {
			indexMeta.AccountCopiedIndexes(published.SegmentInfo)
		}
	}
	// An inspector may have skipped these records while import protection
	// was set. Wake it again after the durable target becomes eligible.
	if indexMeta != nil {
		for _, info := range result.GetIndexInfos() {
			if record, ok := indexMeta.GetIndexJob(info.GetBuildId()); ok {
				indexMeta.NotifyManifestIndexMigration(record)
			}
		}
	}

	// The segment is Flushed and carries every index the snapshot had.
	// Enqueue it so the index inspector builds any index it still lacks.
	meta.NotifySegmentIndexBuild(result.GetSegmentId())
	meta.NotifySegmentStatsBuild(result.GetSegmentId())

	mlog.Info(ctx, "update copy segment info done",
		WrapCopySegmentTaskLog(task, mlog.FieldSegmentID(result.GetSegmentId()),
			mlog.Int64("importedRows", result.GetImportedRows()),
			mlog.Int("binlogFields", len(result.GetBinlogs())),
			mlog.Bool("hasManifestPath", result.GetManifestPath() != ""))...)
	return nil
}

func failCopySegmentSync(ctx context.Context, task CopySegmentTask, copyMeta CopySegmentMeta, err error) error {
	if isForwardRetryRestore(copyMeta.GetJob(ctx, task.GetJobId())) && !IsPermanentSnapshotError(err) {
		return err
	}
	// Only permanent errors end a durable Restore; legacy jobs retain fail-fast.
	updateErr := copyMeta.UpdateTask(ctx, task.GetTaskId(),
		UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskFailed),
		UpdateCopyTaskReason(err.Error()))
	if updateErr != nil {
		mlog.Warn(ctx, "failed to update task state to Failed",
			mlog.FieldTaskID(task.GetTaskId()), mlog.Err(updateErr))
	}

	updateErr = copyMeta.UpdateJobStateAndReleaseRef(ctx, task.GetJobId(),
		UpdateCopyJobState(datapb.CopySegmentJobState_CopySegmentJobFailed),
		UpdateCopyJobReason(err.Error()))
	if updateErr != nil {
		mlog.Warn(ctx, "failed to update job state to Failed",
			mlog.FieldJobID(task.GetJobId()), mlog.Err(updateErr))
	}

	mlog.Warn(ctx, "update copy segment binlogs failed",
		WrapCopySegmentTaskLog(task, mlog.String("err", err.Error()))...)
	return err
}

// submitCopiedManifestIndexOwnership binds each published build to its actual
// target index ID. Build-ID acknowledgements alone cannot prove which definition
// a worker used: that definition may have been dropped and recreated during the
// copy. Read non-empty manifests back, including current-worker results, and
// compare their identities and paths before the segment becomes visible.
func submitCopiedManifestIndexOwnership(ctx context.Context, io *packed.ManifestIOContext, result *datapb.CopySegmentResult,
	task CopySegmentTask, mt *meta.Meta, indexMeta *index.IndexMeta, complete func(map[int64]int64, error),
) error {
	manifestPath := result.GetManifestPath()
	if manifestPath == "" || mt == nil {
		complete(nil, nil)
		return nil
	}
	segment := mt.GetSegment(ctx, result.GetSegmentId())
	if segment == nil || segment.GetStorageVersion() < storage.StorageV3 {
		complete(nil, nil)
		return nil
	}
	if result.ManifestIndexRewritten != nil {
		if !result.GetManifestIndexRewritten() {
			return merr.WrapErrDataIntegrityMsg(
				"copied manifest index rewrite was not completed for segment %d", result.GetSegmentId())
		}
		if len(result.GetManifestIndexBuildIds()) == 0 {
			// Current workers explicitly acknowledge an empty index section.
			complete(nil, nil)
			return nil
		}
	}
	storageConfig := meta.CreateStorageConfig()
	return mt.SubmitManifestIndexRead(ctx, io, manifestPath, storageConfig, func(entries []packed.ManifestIndexInfo, err error) {
		if err != nil {
			complete(nil, merr.Wrapf(err, "failed to read back copied manifest indexes for segment %d", result.GetSegmentId()))
			return
		}
		builds, err := verifyCopiedManifestIndexOwnership(result, task, mt, indexMeta, segment, storageConfig.GetRootPath(), entries)
		complete(builds, err)
	})
}

// Verify the loaded entries without further I/O before publishing any segment.
func verifyCopiedManifestIndexOwnership(result *datapb.CopySegmentResult, task CopySegmentTask, mt *meta.Meta, indexMeta *index.IndexMeta,
	segment *meta.SegmentInfo, rootPath string, entries []packed.ManifestIndexInfo,
) (map[int64]int64, error) {
	if mt.ChunkManager != nil {
		rootPath = mt.ChunkManager.RootPath()
	}
	definitions := make(map[int64]*model.Index)
	if indexMeta != nil {
		for _, idx := range indexMeta.GetIndexesForCollection(task.GetCollectionId(), "") {
			definitions[idx.IndexID] = idx
		}
	}
	copied := make(map[int64]*datapb.VectorScalarIndexInfo, len(result.GetIndexInfos()))
	for _, info := range result.GetIndexInfos() {
		copied[info.GetBuildId()] = info
	}
	publishedBuilds := make(map[int64]int64, len(entries))
	for _, entry := range entries {
		definition := definitions[entry.IndexID]
		if definition == nil || definition.IndexName != entry.IndexName || definition.FieldID != entry.FieldID {
			return nil, merr.WrapErrDataIntegrityMsg(
				"copied manifest of segment %d carries index %d foreign to the current target definition; retry the restore",
				result.GetSegmentId(), entry.IndexID)
		}
		info := copied[entry.BuildID]
		expectedType := meta.GetIndexType(definition.IndexParams)
		if info.GetIndexType() != "" {
			expectedType = info.GetIndexType()
		}
		if entry.IndexType != expectedType {
			return nil, merr.WrapErrDataIntegrityMsg(
				"copied manifest index %d has changed target index type; retry the restore", entry.IndexID)
		}
		if _, ok := meta.ManifestIndexFilePathInfoForSegment(rootPath, segment.SegmentInfo, entry); !ok {
			return nil, merr.Wrapf(merr.ErrDataIntegrity,
				"copied manifest of segment %d has an invalid artifact path for build %d", result.GetSegmentId(), entry.BuildID)
		}
		if info == nil || info.GetIndexName() != entry.IndexName || info.GetFieldId() != entry.FieldID ||
			info.GetVersion() != entry.IndexVersion || info.GetIndexStorePathVersion() != entry.IndexStorePathVersion ||
			!slices.Equal(slices.Sorted(slices.Values(info.GetIndexFilePaths())), slices.Sorted(slices.Values(entry.IndexFileKeys))) {
			return nil, merr.WrapErrDataIntegrityMsg(
				"copied manifest of segment %d does not match copied artifact build %d", result.GetSegmentId(), entry.BuildID)
		}
		if _, exists := publishedBuilds[entry.BuildID]; exists {
			return nil, merr.Wrapf(merr.ErrDataIntegrity, "copied manifest repeats build %d", entry.BuildID)
		}
		publishedBuilds[entry.BuildID] = entry.IndexID
	}
	if result.ManifestIndexRewritten != nil {
		acknowledged := make(map[int64]struct{}, len(result.GetManifestIndexBuildIds()))
		for _, buildID := range result.GetManifestIndexBuildIds() {
			if _, ok := publishedBuilds[buildID]; !ok {
				return nil, merr.WrapErrDataIntegrityMsg("copied manifest is missing acknowledged build %d", buildID)
			}
			acknowledged[buildID] = struct{}{}
		}
		if len(acknowledged) != len(publishedBuilds) {
			return nil, merr.WrapErrDataIntegrityMsg("copied manifest contains unacknowledged indexes")
		}
	}
	// A pre-upgrade copy may already have published flat artifacts. Install
	// every verified build so GC retains its files before and after manifest
	// recovery. Physical-load filtering must not remove artifact ownership.
	return publishedBuilds, nil
}

// validateCopiedManifestIndexPlacement checks the worker result against the
// placement persisted before dispatch. It runs before the target segment is
// made Flushed, so a mismatched or old worker cannot publish a visible segment
// and only then fail index synchronization.
func validateCopiedManifestIndexPlacement(result *datapb.CopySegmentResult,
	task CopySegmentTask, mt *meta.Meta, indexMeta *index.IndexMeta, publishedBuilds map[int64]int64,
) error {
	writeToManifest, known := task.GetIndexWriteToManifest()
	if !known {
		// Pre-upgrade tasks have no dispatch-time placement. The durable result
		// (acknowledgement or compatibility read-back) remains authoritative.
		return nil
	}
	if !writeToManifest && len(publishedBuilds) > 0 {
		return merr.WrapErrDataIntegrityMsg(
			"copied manifest of segment %d contains index entries while manifest publication was disabled at dispatch",
			result.GetSegmentId())
	}
	if !writeToManifest || mt == nil || indexMeta == nil {
		return nil
	}
	// Placement is recorded per task, which can also contain legacy segments.
	// Those segments have no manifest and always retain their etcd index records.
	segment := mt.GetSegment(context.TODO(), result.GetSegmentId())
	if segment == nil || segment.GetStorageVersion() < storage.StorageV3 {
		return nil
	}
	targetIndexNames := make(map[string]struct{})
	for _, index := range indexMeta.GetPhysicalIndexesForCollection(task.GetCollectionId()) {
		if index != nil && !index.IsDeleted {
			targetIndexNames[index.IndexName] = struct{}{}
		}
	}
	for _, indexInfo := range result.GetIndexInfos() {
		if len(indexInfo.GetIndexFilePaths()) == 0 {
			continue
		}
		if _, exists := targetIndexNames[indexInfo.GetIndexName()]; !exists {
			continue
		}
		if expected, known := task.GetIndexStorePathVersion(); known && indexInfo.GetIndexStorePathVersion() != expected {
			return merr.WrapErrDataIntegrityMsg("copied index build %d returned path version %s instead of %s; upgrade the DataNode and retry the restore",
				indexInfo.GetBuildId(), indexInfo.GetIndexStorePathVersion(), expected)
		}
		if _, published := publishedBuilds[indexInfo.GetBuildId()]; !published {
			return merr.WrapErrDataIntegrityMsg(
				"copied manifest of segment %d carries no entry for index %q (buildID %d) while manifest publication was enabled at dispatch; "+
					"the DataNode that ran the copy likely predates manifest index republication - upgrade it and retry the restore",
				result.GetSegmentId(), indexInfo.GetIndexName(), indexInfo.GetBuildId())
		}
	}
	return nil
}

// buildCopySegmentTargetIndexes projects the target collection's index
// definitions into the per-index metadata the worker needs to record a copied
// artifact in the target manifest.
//
// Index identity is remapped across the snapshot boundary: RestoreIndexes()
// allocates new index IDs, and indexName is the only stable key (one JSON field
// can carry several indexes on different paths, so fieldID cannot be used). The
// worker knows the name it copied and nothing else about the target, so the
// mapping is resolved here and shipped with the request.
func buildCopySegmentTargetIndexes(m *meta.Meta, indexMeta *index.IndexMeta, collectionID int64, writeToManifest bool) []*datapb.CopySegmentTargetIndex {
	// Strict exclusivity with the etcd record: with manifest publication off,
	// the copied segment's index records go to etcd (syncVectorScalarIndexes)
	// and its manifest must gain no index entry. An empty map makes the worker
	// miss every definition lookup, so it retracts the inherited entries and
	// writes none of its own.
	if !writeToManifest {
		return nil
	}
	if m == nil || indexMeta == nil {
		return nil
	}
	indexes := indexMeta.GetPhysicalIndexesForCollection(collectionID)
	if len(indexes) == 0 {
		return nil
	}
	targetIndexes := make([]*datapb.CopySegmentTargetIndex, 0, len(indexes))
	for _, idx := range indexes {
		if idx == nil || idx.IsDeleted {
			continue
		}
		indexParams := indexMeta.GetIndexParams(collectionID, idx.IndexID)
		// Keep the legacy Properties wire field unset. Collection parameters
		// must not become a copied artifact's manifest properties.
		targetIndexes = append(targetIndexes, &datapb.CopySegmentTargetIndex{
			IndexName:  idx.IndexName,
			IndexId:    idx.IndexID,
			FieldId:    idx.FieldID,
			ColumnName: meta.CollectionFieldName(m, collectionID, idx.FieldID),
			IndexType:  meta.GetIndexType(indexParams),
		})
	}
	return targetIndexes
}

// taskIndexWriteToManifest returns the placement captured for the task. The
// fallback keeps direct callers and persisted pre-upgrade tasks compatible;
// scheduler dispatch always persists the fallback before issuing the RPC.
func taskIndexWriteToManifest(task CopySegmentTask) (bool, bool) {
	if enabled, ok := task.GetIndexWriteToManifest(); ok {
		return enabled, true
	}
	return index.WriteSegmentIndexToManifest(), false
}

func cloneOptionalBool(value *bool) *bool {
	if value == nil {
		return nil
	}
	return proto.Bool(*value)
}

// ===========================================================================================
// Index Synchronization: Vector and Scalar Indexes
// ===========================================================================================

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
//   - copyMeta: For classifying a permanent task/job failure
//
// Returns:
//   - nil on success
//   - error on failure (permanent errors terminate durable Restore jobs)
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
	task CopySegmentTask, mt *meta.Meta, indexMeta *index.IndexMeta, copyMeta CopySegmentMeta, publishedBuilds map[int64]int64,
) error {
	return syncVectorScalarIndexesWithSummary(ctx, result, task, mt, indexMeta, copyMeta, publishedBuilds, nil)
}

func syncVectorScalarIndexesWithSummary(ctx context.Context, result *datapb.CopySegmentResult,
	task CopySegmentTask, mt *meta.Meta, indexMeta *index.IndexMeta, copyMeta CopySegmentMeta, publishedBuilds map[int64]int64,
	summaries *[]*datapb.SegmentIndexSummary,
) error {
	if len(result.GetIndexInfos()) == 0 {
		return nil
	}
	var seenIndexIDs map[int64]struct{}
	if summaries != nil {
		seenIndexIDs = make(map[int64]struct{}, len(result.GetIndexInfos()))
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
	// A copy target records its indexes in its own manifest: the worker retracts
	// the entries inherited from the source and writes the target's own in the
	// manifest revision this result points at. publishedBuilds comes from the
	// verified manifest read-back, so publication is decided per record, not per manifest pointer.
	// A pointer alone proves nothing: a DataNode that predates republication
	// returns one whose index section is empty, and marking those records
	// published would create a record that cannot be recovered on restart.
	storageV3 := false
	if mt.Segments != nil {
		// StorageV3 bundles intentionally omit legacy PB insert binlogs, so
		// DataNode cannot derive row count from EntriesNum. The target segment was
		// pre-registered from snapshot metadata and remains the authoritative value.
		if segment := mt.GetSegment(ctx, result.GetSegmentId()); segment != nil {
			numRows = segment.GetNumOfRows()
			storageV3 = segment.GetStorageVersion() >= storage.StorageV3
		}
	}
	// Sync each vector/scalar index
	for _, indexInfo := range result.GetIndexInfos() {
		// Manifest artifacts retain their verified index ID. Legacy records
		// resolve by name to support multiple JSON path indexes on one field.
		targetIndexID, published := publishedBuilds[indexInfo.GetBuildId()]
		if !published {
			targetIndexID = indexNameToTargetID[indexInfo.GetIndexName()]
		}
		// A manifest-resident result keeps the verified dispatch-time ID even
		// if a same-name definition is replaced after validation.
		if targetIndexID == 0 {
			mlog.Warn(ctx, "no index definition found for index name in target collection, skip syncing",
				WrapCopySegmentTaskLog(task,
					mlog.String("indexName", indexInfo.GetIndexName()),
					mlog.FieldFieldID(indexInfo.GetFieldId()),
					mlog.Int64("sourceIndexID", indexInfo.GetIndexId()))...)
			continue
		}

		hasArtifact := len(indexInfo.GetIndexFilePaths()) > 0
		manifestResident := storageV3 && published && hasArtifact

		if summaries != nil {
			if hasArtifact && !manifestResident {
				return merr.WrapErrDataIntegrityMsg("copied index artifact is missing from the target manifest")
			}
			if _, exists := seenIndexIDs[targetIndexID]; exists {
				return merr.WrapErrDataIntegrityMsg("copied indexes contain a duplicate index ID")
			}
			seenIndexIDs[targetIndexID] = struct{}{}
			*summaries = append(*summaries, &datapb.SegmentIndexSummary{
				IndexId:             targetIndexID,
				FieldId:             indexInfo.GetFieldId(),
				BuildId:             indexInfo.GetBuildId(),
				HasArtifact:         hasArtifact,
				IndexVersion:        indexInfo.GetVersion(),
				SerializedSize:      uint64(indexInfo.GetIndexSize()),
				MemSize:             metautil.CopiedIndexMemSize(indexInfo),
				VectorEngineVersion: indexInfo.GetCurrentIndexVersion(),
				ScalarEngineVersion: indexInfo.GetCurrentScalarIndexVersion(),
				EncryptionState:     indexInfo.GetEncryptionState(),
				IndexType:           indexInfo.GetIndexType(),
				NumRows:             &numRows,
			})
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
			IndexMemSize:              metautil.CopiedIndexMemSize(indexInfo),
			IndexVersion:              indexInfo.GetVersion(),
			CurrentIndexVersion:       indexInfo.GetCurrentIndexVersion(),
			CurrentScalarIndexVersion: indexInfo.GetCurrentScalarIndexVersion(),
			EncryptionState:           indexInfo.GetEncryptionState(),
			CreatedUTCTime:            uint64(now),
			FinishedUTCTime:           uint64(now),
			NumRows:                   numRows,
			IndexStorePathVersion:     indexInfo.GetIndexStorePathVersion(),
		}

		if manifestResident {
			return merr.WrapErrServiceInternalMsg("published copy index %d requires a segment summary", segIndex.BuildID)
		}
		if err := indexMeta.AddSegmentIndex(ctx, segIndex); err != nil {
			mlog.Warn(ctx, "failed to add segment index",
				WrapCopySegmentTaskLog(task,
					mlog.FieldSegmentID(result.GetSegmentId()),
					mlog.String("indexName", indexInfo.GetIndexName()),
					mlog.FieldIndexID(targetIndexID),
					mlog.Err(err))...)
			return failCopySegmentSync(ctx, task, copyMeta, err)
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

// ===========================================================================================
// Index Synchronization: Text Indexes
// ===========================================================================================

// syncTextIndexes synchronizes text index metadata to segment.
//
// Process flow:
//  1. Update segment with text index logs
//  2. Log success or return a classified sync failure
//
// Parameters:
//   - ctx: Context for cancellation
//   - result: Segment copy result from DataNode
//   - task: Copy segment task
//   - meta: Metadata manager for updating segment
//   - copyMeta: For classifying a permanent task/job failure
//
// Returns:
//   - nil on success
//   - error on failure (permanent errors terminate durable Restore jobs)
//
// Text indexes:
// - Full-text search indexes for VARCHAR fields
// - Stored inline with segment metadata (not in indexMeta)
// - Enables text search queries on restored collection
func syncTextIndexes(ctx context.Context, result *datapb.CopySegmentResult,
	task CopySegmentTask, mt *meta.Meta, copyMeta CopySegmentMeta,
) error {
	if len(result.GetTextIndexInfos()) == 0 {
		return nil
	}

	err := mt.UpdateSegment(result.GetSegmentId(),
		meta.SetTextIndexLogs(result.GetTextIndexInfos()))
	if err != nil {
		mlog.Warn(ctx, "failed to update text index",
			WrapCopySegmentTaskLog(task,
				mlog.FieldSegmentID(result.GetSegmentId()),
				mlog.Err(err))...)
		return failCopySegmentSync(ctx, task, copyMeta, err)
	}

	mlog.Info(ctx, "synced text indexes",
		WrapCopySegmentTaskLog(task,
			mlog.FieldSegmentID(result.GetSegmentId()),
			mlog.Int("count", len(result.GetTextIndexInfos())))...)
	return nil
}

// ===========================================================================================
// Index Synchronization: JSON Key Indexes
// ===========================================================================================

// syncJSONKeyIndexes synchronizes JSON key index metadata to segment.
//
// Process flow:
//  1. Update segment with JSON key index logs
//  2. Log success or return a classified sync failure
//
// Parameters:
//   - ctx: Context for cancellation
//   - result: Segment copy result from DataNode
//   - task: Copy segment task
//   - meta: Metadata manager for updating segment
//   - copyMeta: For classifying a permanent task/job failure
//
// Returns:
//   - nil on success
//   - error on failure (permanent errors terminate durable Restore jobs)
//
// JSON key indexes:
// - Indexes on keys within JSON fields
// - Stored inline with segment metadata (not in indexMeta)
// - Enables efficient queries on JSON field contents
func syncJSONKeyIndexes(ctx context.Context, result *datapb.CopySegmentResult,
	task CopySegmentTask, mt *meta.Meta, copyMeta CopySegmentMeta,
) error {
	if len(result.GetJsonKeyIndexInfos()) == 0 {
		return nil
	}

	err := mt.UpdateSegment(result.GetSegmentId(),
		meta.SetJSONKeyIndexLogs(result.GetJsonKeyIndexInfos()))
	if err != nil {
		mlog.Warn(ctx, "failed to update json key index",
			WrapCopySegmentTaskLog(task,
				mlog.FieldSegmentID(result.GetSegmentId()),
				mlog.Err(err))...)
		return failCopySegmentSync(ctx, task, copyMeta, err)
	}

	mlog.Info(ctx, "synced json key indexes",
		WrapCopySegmentTaskLog(task,
			mlog.FieldSegmentID(result.GetSegmentId()),
			mlog.Int("count", len(result.GetJsonKeyIndexInfos())))...)
	return nil
}

func loadCopySnapshot(ctx context.Context, job CopySegmentJob, snapshots SnapshotSource,
	readManifestIndexes snapshotstorage.ManifestIndexReader, readManifestMeta snapshotstorage.ManifestSnapshotMetaReader,
) (*snapshotstorage.SnapshotData, error) {
	data, _, _, err := loadCopySnapshotWithSegments(ctx, job, snapshots, readManifestIndexes, readManifestMeta)
	return data, err
}

func newCopySnapshotLoader(
	job CopySegmentJob,
	snapshots SnapshotSource,
	readManifestIndexes snapshotstorage.ManifestIndexReader,
	readManifestMeta snapshotstorage.ManifestSnapshotMetaReader,
) func(context.Context) (*snapshotstorage.SnapshotData, *indexpb.StorageConfig, error) {
	perReadTimeout := copySegmentSnapshotReadTimeout()
	return func(loadCtx context.Context) (*snapshotstorage.SnapshotData, *indexpb.StorageConfig, error) {
		readCtx := snapshotstorage.WithSnapshotReadTimeout(loadCtx, perReadTimeout)
		var loaded *snapshotstorage.SnapshotData
		var config *indexpb.StorageConfig
		var err error
		if job.GetExternal() {
			// Pass loadCtx (full load lifetime) so GCS clients with explicit TLS
			// retain a live context in their OAuth2 token source across reads.
			resolved, resolveErr := snapshotstorage.ResolveForeignStorage(
				loadCtx,
				snapshotstorage.InstanceConfigFromParamtable(Params),
				snapshotstorage.DirectionRestore,
				job.GetSnapshotS3Location(),
				job.GetExternalSpec(),
			)
			if resolveErr != nil {
				return nil, nil, resolveErr
			}
			config = resolved.ForeignStorageConfig
			loaded, err = snapshots.ReadExternalSnapshotDataWithChunkManager(
				readCtx,
				resolved.ForeignCM,
				job.GetSnapshotS3Location(),
				true,
			)
			if err == nil {
				err = snapshotstorage.ResolveSnapshotIndexFilesWithStats(readCtx, loaded, resolved.ForeignStorageConfig, readManifestIndexes, readManifestMeta)
			}
		} else if job.GetSnapshotId() > 0 {
			loaded, err = snapshots.ReadSnapshotDataByID(readCtx, job.GetSourceCollectionId(), job.GetSnapshotName(), true, job.GetSnapshotId())
		} else if job.GetPinId() > 0 {
			loaded, err = snapshots.ReadSnapshotDataByPin(readCtx, job.GetSourceCollectionId(), job.GetSnapshotName(), true, job.GetPinId())
		} else {
			loaded, err = snapshots.ReadSnapshotData(readCtx, job.GetSourceCollectionId(), job.GetSnapshotName(), true)
		}
		if err != nil {
			return nil, nil, err
		}
		if expected := job.GetSnapshotId(); expected > 0 && loaded.SnapshotInfo.GetId() != expected {
			return nil, nil, merr.WrapErrDataIntegrityMsg("restore source snapshot has ID %d, expected %d", loaded.SnapshotInfo.GetId(), expected)
		}
		if expected := job.GetSnapshotFingerprint(); expected != "" {
			matched, fingerprintErr := snapshotstorage.VerifySnapshotFingerprint(loaded, expected)
			if fingerprintErr != nil {
				return nil, nil, fingerprintErr
			}
			if !matched {
				return nil, nil, merr.WrapErrDataIntegrityMsg("external snapshot changed after restore job creation")
			}
			if snapshotstorage.IsLegacySnapshotFingerprint(expected) {
				loaded = snapshotstorage.StripSegmentStats(loaded)
			}
		}
		return loaded, config, nil
	}
}

func (t *Task) prewarmJobSnapshot() {
	if t == nil || t.CopyMeta == nil || t.SnapshotMeta == nil {
		return
	}
	job := t.CopyMeta.GetJob(t.Ctx, t.GetJobId())
	concreteJob, ok := job.(*Job)
	if !ok || concreteJob == nil || concreteJob.SnapshotCache == nil {
		return
	}
	var readIndexes snapshotstorage.ManifestIndexReader
	var readMeta snapshotstorage.ManifestSnapshotMetaReader
	if t.Meta != nil {
		readIndexes = t.Meta.ReadManifestIndexesWithIO
		readMeta = t.Meta.ReadManifestSnapshotMetaWithIO
	}
	concreteJob.SnapshotCache.prewarm(t.Ctx, newCopySnapshotLoader(job, t.SnapshotMeta, readIndexes, readMeta))
}

// ShouldDeferDispatch reports whether this pending copy task is waiting on a
// cold background snapshot load and should defer worker placement without
// reserving worker capacity or consuming retry backoff.
func (t *Task) ShouldDeferDispatch() bool {
	if t == nil || t.CopyMeta == nil || t.SnapshotMeta == nil ||
		t.GetState() != datapb.CopySegmentTaskState_CopySegmentTaskPending || t.GetCleanupRequired() {
		return false
	}
	if t.Meta != nil && t.Meta.ProducerChangeGroup(model.SegmentChangeSourceCopySegment, t.GetTaskId(), "") != nil {
		return false
	}
	job := t.CopyMeta.GetJob(t.Ctx, t.GetJobId())
	if job == nil ||
		job.GetState() == datapb.CopySegmentJobState_CopySegmentJobFailed ||
		job.GetState() == datapb.CopySegmentJobState_CopySegmentJobCompleted {
		return false
	}
	concreteJob, ok := job.(*Job)
	if !ok || concreteJob.SnapshotCache == nil {
		return false
	}
	var readIndexes snapshotstorage.ManifestIndexReader
	var readMeta snapshotstorage.ManifestSnapshotMetaReader
	if t.Meta != nil {
		readIndexes = t.Meta.ReadManifestIndexesWithIO
		readMeta = t.Meta.ReadManifestSnapshotMetaWithIO
	}
	loading, _, transientErr := concreteJob.SnapshotCache.prewarm(
		t.Ctx,
		newCopySnapshotLoader(job, t.SnapshotMeta, readIndexes, readMeta),
	)
	if transientErr != nil {
		if job.GetExternal() {
			transientErr = snapshotstorage.RedactExternalError(transientErr, job.GetExternalSpec())
		}
		mlog.Warn(t.Ctx, "retrying copy segment snapshot preload",
			WrapCopySegmentTaskLog(t, mlog.Err(transientErr))...)
	}
	return loading
}

func loadCopySnapshotWithSegments(ctx context.Context, job CopySegmentJob, snapshots SnapshotSource, readManifestIndexes snapshotstorage.ManifestIndexReader, readManifestMeta snapshotstorage.ManifestSnapshotMetaReader) (*snapshotstorage.SnapshotData, map[int64]*datapb.SnapshotSegmentMeta, *indexpb.StorageConfig, error) {
	concreteJob, ok := job.(*Job)
	if !ok || concreteJob.SnapshotCache == nil {
		return nil, nil, nil, merr.WrapErrServiceInternalMsg(
			"copy segment job %d has no snapshot cache",
			job.GetJobId(),
		)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return concreteJob.SnapshotCache.load(ctx, isNonBlockingSnapshotLoad(ctx), false, newCopySnapshotLoader(job, snapshots, readManifestIndexes, readManifestMeta))
}
