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

// DeferrableTask allows a pending task whose coordinator-side inputs are not
// yet ready (such as a cold background snapshot load) to defer placement in
// the current scheduling round without reserving worker capacity or consuming
// retry backoff.
type DeferrableTask interface {
	ShouldDeferDispatch() bool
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
