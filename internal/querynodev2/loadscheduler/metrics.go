// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package loadscheduler

import (
	"time"

	"github.com/milvus-io/milvus/pkg/v3/util/stage"
)

var (
	totalStage       = stage.New("queryNode", "physical_load_scheduler", "total")
	queuedStage      = stage.New("queryNode", "physical_load_scheduler", "queued")
	queueHighStage   = stage.New("queryNode", "physical_load_scheduler", "queue_high")
	queueLowStage    = stage.New("queryNode", "physical_load_scheduler", "queue_low")
	admissionStage   = stage.New("queryNode", "physical_load_scheduler", "admission")
	workerStage      = stage.New("queryNode", "physical_load_scheduler", "worker")
	cleanupStage     = stage.New("queryNode", "physical_load_scheduler", "cleanup")
	poolBlockedStage = stage.New("queryNode", "physical_load_scheduler", "pool_blocked")
)

// Queue boundaries and priority are protected by Scheduler.mu. After execution
// starts, worker/total timers have the same single owner as task completion.
type taskMetrics struct {
	total    stage.Timer
	queued   stage.Timer
	worker   stage.Timer
	cleanup  stage.Timer
	enqueued time.Time
}

func (m *taskMetrics) beginTask() {
	m.total = totalStage.Begin()
	m.queued = queuedStage.Begin()
	m.enqueued = time.Now()
}

func (m *taskMetrics) beginWorker(priority int, err error) {
	m.endQueue(priority, err)
	m.worker = workerStage.Begin()
}

func (m *taskMetrics) beginCleanup(priority int, err error) {
	// Canceled or failed-start tasks may never have entered the worker.
	m.endQueue(priority, err)
	m.cleanup = cleanupStage.Begin()
}

func (m *taskMetrics) endTask(taskErr, cleanupErr error) {
	m.cleanup.End(cleanupErr)
	m.worker.End(taskErr)
	m.total.End(taskErr)
}

func (m *taskMetrics) endQueue(priority int, err error) {
	if m.enqueued.IsZero() {
		return
	}
	m.queued.End(err)
	recorder := queueLowStage
	if priority >= 0 {
		recorder = queueHighStage
	}
	// Priority changes preserve enqueue age. The band is the effective priority
	// at the end of waiting, not necessarily the priority throughout that wait.
	recorder.Observe(time.Since(m.enqueued), stage.Outcome(err))
	m.enqueued = time.Time{}
}

func (s *Scheduler) endPoolBlockedLocked(err error) {
	if s.poolBlocked != nil {
		s.poolBlocked.End(err)
		s.poolBlocked = nil
	}
}
