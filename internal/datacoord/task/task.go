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
	"time"

	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
)

type Task interface {
	GetTaskID() int64
	GetTaskType() taskcommon.Type
	GetTaskState() taskcommon.State
	GetTaskSlot() int64
	// GetTaskResource is the coordinator-side cpu/memory estimate the scheduler
	// places on and the request ships. Never zero; subject to memory admission. A
	// family whose inputs are still resolving answers with an upper bound on
	// itself, and one whose inputs are gone for good answers with the configured
	// floor. CoordinatorTask can retire local work before placement.
	//
	GetTaskResource() taskcommon.Resource
	SetTaskTime(timeType taskcommon.TimeType, time time.Time)
	GetTaskTime(timeType taskcommon.TimeType) time.Time
	GetTaskVersion() int64

	CreateTaskOnWorker(nodeID int64, cluster session.Cluster, resource taskcommon.Resource)
	QueryTaskOnWorker(cluster session.Cluster)
	DropTaskOnWorker(cluster session.Cluster)
}

// PublishingTask splits worker polling from terminal result publication.
// A nil callback means the poll handled the state transition synchronously.
// Otherwise the scheduler runs the callback once before inspecting task state.
// The worker retains its result until successful publication and cleanup.
type PublishingTask interface {
	QueryTaskForPublication(cluster session.Cluster) func()
}

// CoordinatorResult determines how the scheduler handles a local completion attempt.
type CoordinatorResult int

const (
	LocalCompleted CoordinatorResult = iota
	LocalNeedsWorker
	LocalRetry
)

// CoordinatorTask identifies local completion using cached metadata only.
// Completion may cancel assigned work or persist metadata and runs asynchronously
// with a timeout, without reserving worker capacity for a new task.
type CoordinatorTask interface {
	CanCompleteOnCoordinator() bool
	CompleteOnCoordinator(context.Context, session.Cluster) CoordinatorResult
}

// Cancelable is optionally implemented by tasks that support cooperative
// cancellation while remaining tracked in the scheduler until any in-flight
// worker execution finishes and DropTaskOnWorker cleans up the worker entry.
type Cancelable interface {
	Cancel()
	IsCanceled() bool
}

// DropConfirmable is optionally implemented by tasks that require worker-side
// Drop confirmation before the scheduler unregisters the task. When
// DropTaskOnWorkerWithError returns a non-nil error, the scheduler keeps the
// task in runningTasks and retries only Drop (without re-running
// QueryTaskOnWorker) until Drop succeeds or confirms the worker is gone.
type DropConfirmable interface {
	DropTaskOnWorkerWithError(cluster session.Cluster) error
}

// PendingWorkerDropChecker is optionally implemented by DropConfirmable tasks
// so finishCreate can detect when a task reached Finished/Failed while still
// retaining an un-dropped worker assignment and route it into runningTasks for
// confirmed DropTaskOnWorkerWithError instead of unregistering early.
type PendingWorkerDropChecker interface {
	HasPendingWorkerDrop() bool
}

// PrevWorkerVerifier is optionally implemented by tasks that persist a prior
// worker dispatch intent (e.g. pipelining + NodeID > 0) and must reconcile
// that prior worker before requesting a new worker slot.
type PrevWorkerVerifier interface {
	HasPrevWorkerToVerify() bool
	// VerifyPrevWorker reconciles the prior worker assignment. It returns true
	// when the task was adopted into running/terminal state or hit a transient
	// error requiring backoff (no new slot needed this round), and false once
	// the prior worker has been cleared and NodeID reset so the task is ready
	// for normal slot allocation.
	VerifyPrevWorker(cluster session.Cluster) bool
}

func WrapTaskLog(task Task, fields ...mlog.Field) []mlog.Field {
	res := []mlog.Field{
		mlog.Int64("ID", task.GetTaskID()),
		mlog.String("type", task.GetTaskType()),
		mlog.String("state", task.GetTaskState().String()),
	}
	res = append(res, fields...)
	return res
}
