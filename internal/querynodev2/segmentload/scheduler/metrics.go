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

package scheduler

import (
	"context"
	"time"

	"github.com/milvus-io/milvus/pkg/v3/util/stage"
)

var (
	physicalLoadStage = stage.New("queryNode", "physical_load", "total")
	totalStage        = stage.New("queryNode", "physical_load_scheduler", "total")
	queuedStage       = stage.New("queryNode", "physical_load_scheduler", "queued")
	queueHighStage    = stage.New("queryNode", "physical_load_scheduler", "queue_high")
	queueLowStage     = stage.New("queryNode", "physical_load_scheduler", "queue_low")
	admissionStage    = stage.New("queryNode", "physical_load_scheduler", "admission")
	workerStage       = stage.New("queryNode", "physical_load_scheduler", "worker")
	cleanupStage      = stage.New("queryNode", "physical_load_scheduler", "cleanup")
	poolBlockedStage  = stage.New("queryNode", "physical_load_scheduler", "pool_blocked")
)

// AdmissionOutcome keeps the pacer and scheduler consistent on transient refusals.
func AdmissionOutcome(ctx context.Context, retry bool, err error) stage.Result {
	if canceled := ctx.Err(); canceled != nil {
		return stage.Outcome(canceled)
	}
	if retry && err != nil {
		return stage.NotReady
	}
	return stage.Outcome(err)
}

// Queue boundaries and priority are protected by Scheduler.mu. After execution
// starts, worker/total timers have the same single owner as task completion.
type taskMetrics struct {
	loadStarted bool
	load        stage.Timer
	total       stage.Timer
	queued      stage.Timer
	worker      stage.Timer
	cleanup     stage.Timer
	enqueued    time.Time
}

// BeginPhysicalLoad starts timing once after metadata fetch. Release ends a
// failed attempt. After Submit succeeds only the scheduler can end it.
func (p *Permit) BeginPhysicalLoad() {
	t := p.task
	t.scheduler.mu.Lock()
	defer t.scheduler.mu.Unlock()
	if t.state != preparing || t.metrics.loadStarted {
		return
	}
	t.metrics.load = physicalLoadStage.Begin()
	t.metrics.loadStarted = true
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
	result := stage.Outcome(taskErr)
	m.worker.EndResult(result)
	m.total.EndResult(result)
	m.load.EndResult(result)
}

func (m *taskMetrics) endQueue(priority int, err error) {
	if m.enqueued.IsZero() {
		return
	}
	result := stage.Outcome(err)
	m.queued.EndResult(result)
	recorder := queueLowStage
	if priority >= 0 {
		recorder = queueHighStage
	}
	// Priority changes preserve enqueue age. The band is the effective priority
	// at the end of waiting, not necessarily the priority throughout that wait.
	recorder.Observe(time.Since(m.enqueued), result)
	m.enqueued = time.Time{}
}

func (s *Scheduler) endPoolBlockedLocked(err error) {
	if s.poolBlocked != nil {
		s.poolBlocked.End(err)
		s.poolBlocked = nil
	}
}
