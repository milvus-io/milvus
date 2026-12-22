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
	"sync"
	"sync/atomic"

	"github.com/cockroachdb/errors"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const CanceledChannelDropReason = "compaction task canceled: channel dropped"

var (
	_ task.PrevWorkerVerifier = (*MixCompactionTask)(nil)
	_ task.PrevWorkerVerifier = (*L0CompactionTask)(nil)
	_ task.PrevWorkerVerifier = (*ClusteringCompactionTask)(nil)
	_ task.PrevWorkerVerifier = (*BumpSchemaVersionTask)(nil)
)

// RestartDropVerifier is implemented by compaction tasks recovered on restart
// that still reference a worker NodeID or AnalyzeTaskID. While enabled,
// GetTaskState returns taskcommon.InProgress so globalTaskScheduler tracks them
// in runningTasks until worker completion and confirmed DropTaskOnWorkerWithError.
type RestartDropVerifier interface {
	MarkRestartVerifyDrop()
}

// DispatchedNodeTracker exposes the last worker node ID persisted/dispatched
// for a task so RemoveTasksByChannel never removes a task from pendingTasks
// while a prior worker still requires confirmed Drop.
type DispatchedNodeTracker interface {
	LastDispatchedNodeID() int64
}

type cancelFlag struct {
	canceled             atomic.Bool
	lastDispatchedNodeID atomic.Int64
	restartVerifyDrop    atomic.Bool
	workerDropConfirmed  atomic.Bool
	// stateMu serializes read-modify-save task metadata updates across
	// concurrent Process() and scheduler callbacks (Create/Query/Drop).
	stateMu  sync.Mutex
	stateGen atomic.Uint64
}

func (f *cancelFlag) Cancel() {
	f.canceled.Store(true)
}

func (f *cancelFlag) IsCanceled() bool {
	return f.canceled.Load()
}

func (f *cancelFlag) RecordDispatchedNode(nodeID int64) {
	if nodeID > 0 {
		f.workerDropConfirmed.Store(false)
		f.lastDispatchedNodeID.Store(nodeID)
	}
}

func (f *cancelFlag) ClearDispatchedNode() {
	f.lastDispatchedNodeID.Store(0)
}

func (f *cancelFlag) MarkWorkerDropConfirmed() {
	f.workerDropConfirmed.Store(true)
}

func (f *cancelFlag) ClearWorkerDropConfirmed() {
	f.workerDropConfirmed.Store(false)
}

func (f *cancelFlag) IsWorkerDropConfirmed() bool {
	return f.workerDropConfirmed.Load()
}

type prevWorkerCheckOutcome int

const (
	// prevWorkerCleared means any prior worker assignment is confirmed absent or
	// dropped and NodeID has been persisted as NullNodeID; caller may dispatch.
	prevWorkerCleared prevWorkerCheckOutcome = iota
	// prevWorkerAdopted means the prior worker is actively executing or already
	// completed the plan; caller must adopt (executing, prevNodeID) into
	// runningTasks without double-dispatching.
	prevWorkerAdopted
	// prevWorkerRetryLater means QueryCompaction, DropCompaction, or clearing
	// NodeID failed transiently; keep (pipelining, prevNodeID) and retry later.
	prevWorkerRetryLater
)

// verifyOrClearPrevWorker reconciles a persisted (pipelining, prevNodeID > 0)
// dispatch intent before building/re-dispatching a compaction plan:
//   - executing/pipelining/completed on prevNodeID -> adopt without double-dispatch
//   - failed with real FailStatus (non-nil, non-OK) -> adopt so normal
//     QueryTaskOnWorker preserves failure reason and retry accounting uniformly
//   - bare failed (nil/OK FailStatus) / timeout / unknown / ErrCompactionResultNotFound
//     -> confirm Drop then clear NodeID
//   - ErrNodeNotFound -> clear NodeID directly
//   - transient Query/Drop/save error -> keep (pipelining, prevNodeID) for retry
func verifyOrClearPrevWorker(
	planID int64,
	prevNodeID int64,
	cluster session.Cluster,
	flag *cancelFlag,
	clearNodeID func() error,
) prevWorkerCheckOutcome {
	if prevNodeID <= 0 {
		return prevWorkerCleared
	}
	if !flag.IsWorkerDropConfirmed() {
		res, err := cluster.QueryCompaction(prevNodeID, &datapb.CompactionStateRequest{PlanID: planID})
		if err != nil {
			if errors.Is(err, merr.ErrNodeNotFound) {
				flag.MarkWorkerDropConfirmed()
			} else if errors.Is(err, merr.ErrCompactionResultNotFound) {
				if dropErr := cluster.DropCompaction(prevNodeID, planID); dropErr != nil && !errors.Is(dropErr, merr.ErrNodeNotFound) {
					mlog.Warn(context.TODO(), "failed to drop previous worker plan after result not found",
						mlog.Int64("planID", planID), mlog.FieldNodeID(prevNodeID), mlog.Err(dropErr))
					return prevWorkerRetryLater
				}
				flag.MarkWorkerDropConfirmed()
			} else {
				mlog.Warn(context.TODO(), "transient query error verifying previous worker before redispatch",
					mlog.Int64("planID", planID), mlog.FieldNodeID(prevNodeID), mlog.Err(err))
				return prevWorkerRetryLater
			}
		} else if res == nil {
			mlog.Warn(context.TODO(), "nil query result verifying previous worker before redispatch",
				mlog.Int64("planID", planID), mlog.FieldNodeID(prevNodeID))
			return prevWorkerRetryLater
		} else {
			switch res.GetState() {
			case datapb.CompactionTaskState_pipelining,
				datapb.CompactionTaskState_executing,
				datapb.CompactionTaskState_completed:
				return prevWorkerAdopted
			case datapb.CompactionTaskState_failed:
				if res.GetFailStatus() != nil && !merr.Ok(res.GetFailStatus()) {
					return prevWorkerAdopted
				}
				if dropErr := cluster.DropCompaction(prevNodeID, planID); dropErr != nil && !errors.Is(dropErr, merr.ErrNodeNotFound) {
					mlog.Warn(context.TODO(), "failed to drop previous worker plan before redispatch",
						mlog.Int64("planID", planID), mlog.FieldNodeID(prevNodeID), mlog.Err(dropErr))
					return prevWorkerRetryLater
				}
				flag.MarkWorkerDropConfirmed()
			default:
				if dropErr := cluster.DropCompaction(prevNodeID, planID); dropErr != nil && !errors.Is(dropErr, merr.ErrNodeNotFound) {
					mlog.Warn(context.TODO(), "failed to drop previous worker plan before redispatch",
						mlog.Int64("planID", planID), mlog.FieldNodeID(prevNodeID), mlog.Err(dropErr))
					return prevWorkerRetryLater
				}
				flag.MarkWorkerDropConfirmed()
			}
		}
	}
	if err := clearNodeID(); err != nil {
		mlog.Warn(context.TODO(), "failed to clear previous NodeID after worker drop confirmation",
			mlog.Int64("planID", planID), mlog.FieldNodeID(prevNodeID), mlog.Err(err))
		return prevWorkerRetryLater
	}
	flag.ClearDispatchedNode()
	flag.ClearWorkerDropConfirmed()
	return prevWorkerCleared
}

func verifyPrevWorkerTask(
	getProto func() *datapb.CompactionTask,
	cluster session.Cluster,
	flag *cancelFlag,
	updateIf func(func(*datapb.CompactionTask) bool, ...compactionTaskOpt) (bool, error),
	setInMemory func(...compactionTaskOpt),
) bool {
	prev := getProto().GetNodeID()
	if prev <= 0 {
		return false
	}
	switch verifyOrClearPrevWorker(getProto().GetPlanID(), prev, cluster, flag, func() error {
		_, saveErr := updateIf(func(cur *datapb.CompactionTask) bool {
			return cur.GetNodeID() == prev
		}, SetNodeID(task.NullNodeID))
		return saveErr
	}) {
	case prevWorkerAdopted:
		if _, saveErr := updateIf(func(cur *datapb.CompactionTask) bool {
			return cur.GetState() == datapb.CompactionTaskState_pipelining && cur.GetNodeID() == prev
		}, SetState(datapb.CompactionTaskState_executing), SetNodeID(prev)); saveErr != nil {
			setInMemory(SetState(datapb.CompactionTaskState_executing), SetNodeID(prev))
		}
		return true
	case prevWorkerRetryLater:
		if flag.IsCanceled() {
			if _, saveErr := updateIf(func(cur *datapb.CompactionTask) bool {
				return cur.GetState() == datapb.CompactionTaskState_pipelining && cur.GetNodeID() == prev
			}, SetState(datapb.CompactionTaskState_executing), SetNodeID(prev)); saveErr != nil {
				setInMemory(SetState(datapb.CompactionTaskState_executing), SetNodeID(prev))
			}
		}
		return true
	default:
		return false
	}
}

func (f *cancelFlag) LastDispatchedNodeID() int64 {
	return f.lastDispatchedNodeID.Load()
}

func (f *cancelFlag) MarkRestartVerifyDrop() {
	f.workerDropConfirmed.Store(false)
	f.restartVerifyDrop.Store(true)
}

func (f *cancelFlag) ClearRestartVerifyDrop() {
	f.restartVerifyDrop.Store(false)
}

func (f *cancelFlag) IsRestartVerifyDrop() bool {
	return f.restartVerifyDrop.Load()
}

// isDefiniteCreateReject reports whether a CreateCompaction error proves the
// worker did not enqueue the plan (e.g. missing node or pre-enqueue validation
// rejection). Ambiguous transport/timeout errors and ErrDuplicatedCompactionTask
// return false so canceled tasks keep tracking the target worker via Query + Drop.
func isDefiniteCreateReject(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return false
	}
	if errors.Is(err, merr.ErrDuplicatedCompactionTask) ||
		errors.Is(err, merr.ErrServiceUnavailable) ||
		errors.Is(err, merr.ErrIoFailed) {
		return false
	}
	if errors.Is(err, merr.ErrNodeNotFound) ||
		errors.Is(err, merr.ErrServiceNotReady) ||
		errors.Is(err, merr.ErrParameterInvalid) ||
		errors.Is(err, merr.ErrIllegalCompactionPlan) ||
		errors.Is(err, merr.ErrServiceUnimplemented) ||
		errors.Is(err, merr.ErrServiceInternal) {
		return true
	}
	if st, ok := status.FromError(err); ok {
		switch st.Code() {
		case codes.InvalidArgument, codes.FailedPrecondition, codes.Unimplemented, codes.PermissionDenied, codes.Unauthenticated:
			return true
		case codes.DeadlineExceeded, codes.Unavailable, codes.Canceled, codes.Unknown, codes.Aborted, codes.ResourceExhausted, codes.Internal:
			return false
		}
	}
	return false
}

type CompactionTask interface {
	task.Task
	// Process performs the task's state machine
	//
	// Returns:
	//   - <bool>:  whether the task state machine ends.
	//
	// Notes:
	//
	//	`end` doesn't mean the task completed, its state may be completed or failed or timeout.
	Process() bool
	// Clean performs clean logic for a fail/timeout task
	Clean() bool
	BuildCompactionRequest() (*datapb.CompactionPlan, error)
	GetSlotUsage() int64
	GetLabel() string

	SetTask(*datapb.CompactionTask)
	GetTaskProto() *datapb.CompactionTask
	ShadowClone(opts ...compactionTaskOpt) *datapb.CompactionTask

	SetNodeID(UniqueID) error
	NeedReAssignNodeID() bool
	SaveTaskMeta() error
}

// IsL0Compaction includes restore materialization using the ordinary L0 executor.
func IsL0Compaction(typ datapb.CompactionType) bool {
	return typ == datapb.CompactionType_Level0DeleteCompaction || typ == datapb.CompactionType_RestoreLevel0DeleteCompaction
}

type compactionTaskOpt func(task *datapb.CompactionTask)

func SetNodeID(nodeID int64) compactionTaskOpt {
	return func(task *datapb.CompactionTask) {
		task.NodeID = nodeID
	}
}

// compactionFailReason renders the typed failure a worker carried back in
// CompactionPlanResult.FailStatus into a persistable fail_reason. Before the
// worker carried a status, every failure was reduced to a bare `failed` state
// with no code or reason to diagnose from.
func compactionFailReason(result *datapb.CompactionPlanResult) string {
	st := result.GetFailStatus()
	if st == nil {
		return "compaction failed in datanode"
	}
	return fmt.Sprintf("compaction failed in datanode: code=%d, retriable=%t, %s",
		st.GetCode(), st.GetRetriable(), st.GetReason())
}

const (
	// clusteringRetryRequeueMarker marks a persisted (pipelining, prevNodeID > 0)
	// task whose RetryTimes was ALREADY incremented by QueryTaskOnWorker after a
	// retryable worker failure and only needs confirmed DropCompaction + NodeID
	// clearance before dispatching the approved retry.
	clusteringRetryRequeueMarker = "clustering compaction worker failure retryable: pending worker drop"
	// clusteringDispatchIntentMarker marks a Phase 1 (pipelining, nodeID > 0)
	// dispatch intent persisted immediately before CreateCompaction whose
	// RetryTimes has NOT yet been incremented for this attempt.
	clusteringDispatchIntentMarker = "clustering compaction dispatch pending"
)

// IsInternalFailReasonMarker reports whether reason is an internal compaction
// state-machine marker stored in FailReason rather than a user-facing failure.
func IsInternalFailReasonMarker(reason string) bool {
	return reason == clusteringRetryRequeueMarker || reason == clusteringDispatchIntentMarker
}

// SanitizeFailReason strips internal state-machine markers so public APIs and
// metrics never expose them as user-facing failure reasons.
func SanitizeFailReason(reason string) string {
	if IsInternalFailReasonMarker(reason) {
		return ""
	}
	return reason
}

func clearInternalFailReasonMarker() compactionTaskOpt {
	return func(task *datapb.CompactionTask) {
		if IsInternalFailReasonMarker(task.FailReason) {
			task.FailReason = ""
		}
	}
}

func setFailReason(reason string) compactionTaskOpt {
	return func(task *datapb.CompactionTask) {
		task.FailReason = reason
	}
}

func setEndTime(endTime int64) compactionTaskOpt {
	return func(task *datapb.CompactionTask) {
		task.EndTime = endTime
	}
}

func setResultSegments(segments []int64) compactionTaskOpt {
	return func(task *datapb.CompactionTask) {
		task.ResultSegments = segments
	}
}

func setTmpSegments(segments []int64) compactionTaskOpt {
	return func(task *datapb.CompactionTask) {
		task.TmpSegments = segments
	}
}

func SetState(state datapb.CompactionTaskState) compactionTaskOpt {
	return func(task *datapb.CompactionTask) {
		if isCompactionTerminalOutcome(state) &&
			task.GetTerminalState() == datapb.CompactionTaskState_unknown {
			task.TerminalState = state
		} else if state == datapb.CompactionTaskState_cleaned &&
			task.GetTerminalState() == datapb.CompactionTaskState_unknown &&
			isCompactionTerminalOutcome(task.GetState()) {
			// Tasks persisted before terminal_state was introduced still retain
			// their outcome until the first cleanup transition after upgrade.
			task.TerminalState = task.GetState()
		}
		task.State = state
		if task.FailReason != "" && !IsInternalFailReasonMarker(task.FailReason) {
			return
		}
		switch state {
		case datapb.CompactionTaskState_failed:
			task.FailReason = "compaction task failed"
		case datapb.CompactionTaskState_timeout:
			task.FailReason = "compaction task timed out"
		}
	}
}

func isCompactionTerminalOutcome(state datapb.CompactionTaskState) bool {
	return state == datapb.CompactionTaskState_completed ||
		state == datapb.CompactionTaskState_failed ||
		state == datapb.CompactionTaskState_timeout
}

func SetStartTime(startTime int64) compactionTaskOpt {
	return func(task *datapb.CompactionTask) {
		task.StartTime = startTime
	}
}

func SetCreateTs(createTS uint64) compactionTaskOpt {
	return func(task *datapb.CompactionTask) {
		task.CreateTs = createTS
	}
}

func setRetryTimes(retryTimes int32) compactionTaskOpt {
	return func(task *datapb.CompactionTask) {
		task.RetryTimes = retryTimes
	}
}

func setLastStateStartTime(lastStateStartTime int64) compactionTaskOpt {
	return func(task *datapb.CompactionTask) {
		task.LastStateStartTime = lastStateStartTime
	}
}

func setAnalyzeTaskID(id int64) compactionTaskOpt {
	return func(task *datapb.CompactionTask) {
		task.AnalyzeTaskID = id
	}
}

func setAnalyzeVersion(version int64) compactionTaskOpt {
	return func(task *datapb.CompactionTask) {
		task.AnalyzeVersion = version
	}
}

// PromotePublishedCompleted corrects a task whose outputs/partition stats were
// already published to completed, syncing TerminalState and clearing FailReason.
func PromotePublishedCompleted() compactionTaskOpt {
	return func(task *datapb.CompactionTask) {
		task.State = datapb.CompactionTaskState_completed
		task.TerminalState = datapb.CompactionTaskState_completed
		task.FailReason = ""
	}
}

// PromoteCanceledFailed transitions a canceled task (including one that raced
// with DataNode timeout) to failed, syncing TerminalState and FailReason.
func PromoteCanceledFailed(reason string) compactionTaskOpt {
	return func(task *datapb.CompactionTask) {
		task.State = datapb.CompactionTaskState_failed
		task.TerminalState = datapb.CompactionTaskState_failed
		if task.FailReason == "" || IsInternalFailReasonMarker(task.FailReason) {
			if reason != "" {
				task.FailReason = reason
			} else {
				task.FailReason = CanceledChannelDropReason
			}
		}
	}
}

// isCompactionTaskFinished returns true if the task has reached a terminal state
// (timeout, completed, cleaned, or unknown) and requires no further processing.
func isCompactionTaskFinished(t *datapb.CompactionTask) bool {
	switch t.GetState() {
	case datapb.CompactionTaskState_timeout,
		datapb.CompactionTaskState_completed,
		datapb.CompactionTaskState_cleaned,
		datapb.CompactionTaskState_unknown:
		return true
	default:
		return false
	}
}

// isCompactionTaskCleaned returns true if the task has been cleaned
// (cleaned, or unknown) and requires no further processing.
func IsCompactionTaskCleaned(t *datapb.CompactionTask) bool {
	switch t.GetState() {
	case datapb.CompactionTaskState_cleaned,
		datapb.CompactionTaskState_unknown:
		return true
	default:
		return false
	}
}
