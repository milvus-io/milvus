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
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// A task with controllable RPC outcomes. Tests read it after schedule/check
// have joined their callbacks.
type admissionTask struct {
	Task
	id                              int64
	kind                            taskcommon.Type
	state                           taskcommon.State
	create                          func() taskcommon.State
	query                           func() taskcommon.State
	times                           taskcommon.Times
	creates, queries, drops, prices int
}

func newBuild(id int64) *admissionTask {
	return &admissionTask{id: id, kind: taskcommon.Index, state: taskcommon.Init}
}

func (t *admissionTask) GetTaskID() int64               { return t.id }
func (t *admissionTask) GetTaskType() taskcommon.Type   { return t.kind }
func (t *admissionTask) GetTaskState() taskcommon.State { return t.state }
func (t *admissionTask) GetTaskSlot() int64             { return 1 }
func (t *admissionTask) GetTaskVersion() int64          { return 1 }
func (t *admissionTask) SetTaskTime(kind taskcommon.TimeType, at time.Time) {
	t.times.SetTaskTime(kind, at)
}

func (t *admissionTask) GetTaskTime(kind taskcommon.TimeType) time.Time {
	return kind.GetTaskTime(&t.times)
}

func (t *admissionTask) GetTaskResource() taskcommon.Resource {
	t.prices++
	return taskcommon.Resource{CPU: 1, Memory: 1}
}

func (t *admissionTask) CreateTaskOnWorker(int64, session.Cluster, taskcommon.Resource) {
	t.creates++
	if t.create != nil {
		t.state = t.create()
		return
	}
	t.state = taskcommon.InProgress
}

func (t *admissionTask) QueryTaskOnWorker(session.Cluster) {
	t.queries++
	if t.query != nil {
		t.state = t.query()
	}
}

func (t *admissionTask) DropTaskOnWorker(session.Cluster) { t.drops++ }

func admissionScheduler(t *testing.T) (*globalTaskScheduler, func(int)) {
	t.Helper()
	pt := paramtable.Get()
	key := pt.DataCoordCfg.MaxInProgressIndexTasks.Key
	t.Cleanup(func() { pt.Reset(key) })
	cluster := session.NewMockCluster(t)
	cluster.EXPECT().QuerySlot().RunAndReturn(func() map[int64]*session.WorkerSlots {
		return map[int64]*session.WorkerSlots{1: {AvailableSlots: 100}}
	}).Maybe()
	s := NewGlobalTaskScheduler(context.Background(), cluster).(*globalTaskScheduler)
	t.Cleanup(s.Stop)
	return s, func(n int) { require.NoError(t, pt.Save(key, fmt.Sprint(n))) }
}

func TestIndexAdmissionHotUpdate(t *testing.T) {
	s, limit := admissionScheduler(t)
	for id := int64(1); id <= 4; id++ {
		s.Enqueue(newBuild(id))
	}
	s.schedule()
	require.Equal(t, 4, s.runningTasks.Len(), "unlimited by default")
	limit(2)
	for id := int64(5); id <= 10; id++ {
		s.Enqueue(newBuild(id))
	}
	s.schedule()
	require.Equal(t, 4, s.runningTasks.Len(), "lowering the cap does not cancel running builds")
	s.RemoveTask(1)
	s.RemoveTask(2)
	s.schedule()
	require.Equal(t, 2, s.runningTasks.Len())
	s.RemoveTask(3)
	s.schedule()
	require.True(t, s.runningTasks.Contain(5))
	require.Equal(t, 2, s.runningTasks.Len())
	limit(4)
	s.schedule()
	require.Equal(t, 4, s.runningTasks.Len())
	limit(0)
	s.schedule()
	require.Equal(t, 7, s.runningTasks.Len())
	limit(-1)
	s.Enqueue(newBuild(11))
	s.schedule()
	require.Equal(t, 8, s.runningTasks.Len())
}

func TestIndexAdmissionRecovery(t *testing.T) {
	s, limit := admissionScheduler(t)
	limit(1)
	finish := s.BeginIndexRecovery()
	waiting := newBuild(1)
	s.Enqueue(waiting)
	s.schedule()
	require.Zero(t, waiting.prices)
	first, second := newBuild(2), newBuild(3)
	first.state, second.state = taskcommon.InProgress, taskcommon.InProgress
	s.Enqueue(first)
	s.Enqueue(first)
	s.Enqueue(second)
	finish()
	s.schedule()
	s.check()
	s.check()
	require.Equal(t, 1, first.queries)
	require.Equal(t, 1, second.queries)
	require.Zero(t, waiting.creates)
	s.RemoveTask(2)
	s.RemoveTask(2)
	s.schedule()
	require.Zero(t, waiting.creates)
	second.query = func() taskcommon.State { return taskcommon.Finished }
	s.nextChecks.Remove(3)
	s.check()
	s.schedule()
	require.Equal(t, 1, waiting.creates)
	require.Equal(t, 1, second.drops)
}

func TestIndexAdmissionReleases(t *testing.T) {
	for _, action := range []string{"remove", "abort", "finalize"} {
		t.Run(action, func(t *testing.T) {
			s, limit := admissionScheduler(t)
			limit(1)
			first, next := newBuild(1), newBuild(2)
			s.Enqueue(first)
			s.Enqueue(next)
			s.schedule()
			require.Zero(t, next.prices)
			remove := func() {
				switch action {
				case "remove":
					s.RemoveTask(1)
				case "abort":
					s.AbortAndRemoveTask(1)
				case "finalize":
					s.Finalize(1, func() {})
				}
			}
			remove()
			require.False(t, s.indexSlots.blocked())
			s.schedule()
			require.Equal(t, 1, next.creates)
			remove()
			require.True(t, s.indexSlots.blocked(), "duplicate removal cannot free another build")
			if action == "abort" {
				require.Equal(t, 1, first.drops)
			}
		})
	}
}

func TestIndexAdmissionQueryResult(t *testing.T) {
	for _, state := range []taskcommon.State{taskcommon.None, taskcommon.Failed, taskcommon.Finished, taskcommon.Init, taskcommon.Retry} {
		t.Run(state.String(), func(t *testing.T) {
			s, limit := admissionScheduler(t)
			limit(1)
			first, next := newBuild(1), newBuild(2)
			first.query = func() taskcommon.State { return state }
			s.Enqueue(first)
			s.Enqueue(next)
			s.schedule()
			s.check()
			require.False(t, s.indexSlots.blocked())
			s.schedule()
			require.Equal(t, 1, next.creates)
			if state != taskcommon.Init && state != taskcommon.Retry {
				require.False(t, s.tasks.Contain(1))
				return
			}
			require.True(t, s.taskInBackoff(first))
			s.backoffs.Remove(1)
			s.schedule()
			require.NotNil(t, s.pendingTasks.Get(1))
			require.Equal(t, 1, first.creates)
			s.RemoveTask(2)
			s.schedule()
			if state == taskcommon.Retry {
				require.Equal(t, 1, first.creates)
				require.False(t, s.indexSlots.blocked())
				return
			}
			require.Equal(t, 2, first.creates)
			require.True(t, s.indexSlots.blocked())
		})
	}
}

func TestIndexAdmissionCreateRollback(t *testing.T) {
	for _, state := range []taskcommon.State{taskcommon.None, taskcommon.Failed, taskcommon.Finished, taskcommon.Init, taskcommon.Retry} {
		t.Run(state.String(), func(t *testing.T) {
			s, limit := admissionScheduler(t)
			limit(1)
			first := newBuild(1)
			first.create = func() taskcommon.State { return state }
			s.Enqueue(first)
			s.schedule()
			require.False(t, s.indexSlots.blocked())
			second := newBuild(2)
			s.Enqueue(second)
			s.schedule()
			require.Equal(t, 1, second.creates)
			require.Equal(t, 1, first.creates)
		})
	}
	t.Run("placement and pool rejection", func(t *testing.T) {
		s, limit := admissionScheduler(t)
		limit(1)
		cluster := session.NewMockCluster(t)
		cluster.EXPECT().QuerySlot().Return(nil).Once()
		original := s.cluster
		s.cluster = cluster
		first := newBuild(1)
		s.Enqueue(first)
		s.schedule()
		require.False(t, s.indexSlots.blocked())
		s.cluster = original
		s.execPool.Release()
		s.schedule()
		require.False(t, s.indexSlots.blocked())
		s.execPool = conc.NewPool[struct{}](1)
		defer s.execPool.Release()
		s.schedule()
		require.Equal(t, 1, first.creates)
	})
}

func TestIndexAdmissionConcurrentReservations(t *testing.T) {
	s, limit := admissionScheduler(t)
	const capacity = 3
	limit(capacity)
	var started atomic.Int32
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	for id := int64(1); id <= 20; id++ {
		task := newBuild(id)
		task.create = func() taskcommon.State {
			started.Add(1)
			<-release
			return taskcommon.InProgress
		}
		s.Enqueue(task)
	}
	done := make(chan struct{})
	go func() { s.schedule(); close(done) }()
	require.Eventually(t, func() bool { return started.Load() >= capacity }, time.Second, time.Millisecond)
	// All three RPCs are in flight. A second round must not spend their slots.
	s.schedule()
	assert.Zero(t, s.runningTasks.Len())
	unblock()
	<-done
	require.EqualValues(t, capacity, started.Load())
	require.Equal(t, 20-capacity, s.pendingTasks.TaskCount())
}

func TestIndexAdmissionStaleCallback(t *testing.T) {
	for _, initial := range []taskcommon.State{taskcommon.Init, taskcommon.InProgress} {
		t.Run(initial.String(), func(t *testing.T) {
			s, limit := admissionScheduler(t)
			limit(1)
			queued, release := make(chan struct{}), make(chan struct{})
			pool := conc.NewPool[struct{}](1, conc.WithPreHandler(func() {
				close(queued)
				<-release
			}))
			defer pool.Release()
			run := s.schedule
			if initial == taskcommon.Init {
				s.execPool.Release()
				s.execPool = pool
			} else {
				s.checkPool.Release()
				s.checkPool = pool
				run = s.check
			}
			task := newBuild(1)
			task.state = initial
			s.Enqueue(task)
			done := make(chan struct{})
			go func() { run(); close(done) }()
			<-queued
			assert.True(t, s.indexSlots.blocked())
			s.Finalize(1, func() {
				assert.False(t, s.indexSlots.blocked())
				task.state = taskcommon.InProgress
			})
			s.Enqueue(task)
			close(release)
			<-done
			require.Zero(t, task.creates)
			require.Zero(t, task.queries)
			require.True(t, s.indexSlots.blocked())
			s.RemoveTask(1)
			require.False(t, s.indexSlots.blocked())
		})
	}
}

func TestIndexAdmissionRecoveredRetry(t *testing.T) {
	s, limit := admissionScheduler(t)
	limit(1)
	retry, running := newBuild(1), newBuild(2)
	retry.state = taskcommon.Retry
	s.Enqueue(retry)
	require.False(t, s.indexSlots.blocked())
	s.Enqueue(running)
	s.schedule()
	s.check()
	require.Equal(t, 1, retry.queries, "recovered Retry still gets its existing worker check")
	require.Equal(t, 1, running.queries)
	s.backoffs.Remove(1)
	s.schedule()
	require.Zero(t, retry.creates)
	require.NotNil(t, s.pendingTasks.Get(1))
	s.RemoveTask(2)
	s.schedule()
	require.Zero(t, retry.creates, "Retry without a reset is not safe to dispatch")
	require.False(t, s.indexSlots.blocked())
	require.False(t, s.tasks.Contain(1))
}

type probedBuild struct {
	*admissionTask
	probes *atomic.Int32
	local  bool
}

func (b *probedBuild) CanCompleteOnCoordinator() bool {
	b.probes.Add(1)
	return b.local
}

func (b *probedBuild) CompleteOnCoordinator(context.Context, session.Cluster) CoordinatorResult {
	b.state = taskcommon.Finished
	return LocalCompleted
}

func TestIndexAdmissionBypassesBacklog(t *testing.T) {
	s, limit := admissionScheduler(t)
	limit(1)
	// Only the first round needs worker slots. After that the only
	// pending work is the capped index backlog.
	cluster := session.NewMockCluster(t)
	cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{1: {AvailableSlots: 5}}).Once()
	s.cluster = cluster
	head := newBuild(1)
	s.Enqueue(head)
	var probes atomic.Int32
	for id := int64(2); id <= 1024; id++ {
		s.Enqueue(&probedBuild{admissionTask: newBuild(id), probes: &probes})
	}
	local := &probedBuild{admissionTask: newBuild(1025), probes: &probes, local: true}
	s.Enqueue(local)
	for i, kind := range []taskcommon.Type{taskcommon.Compaction, taskcommon.Import, taskcommon.Stats, taskcommon.Analyze} {
		other := newBuild(int64(2000 + i))
		other.kind = kind
		s.Enqueue(other)
	}
	// Enqueue classifies each CoordinatorTask once to populate localReady;
	// capped scheduling rounds must not re-probe the full index backlog.
	probes.Store(0)
	s.schedule()
	require.LessOrEqual(t, probes.Swap(0), int32(128), "the first capped round must not walk the full index backlog")
	require.Equal(t, 1, head.creates)
	require.Equal(t, 5, s.runningTasks.Len())
	require.GreaterOrEqual(t, s.GetPendingTaskCount(taskcommon.Index), 1023)
	for round := 0; round < 10; round++ {
		s.schedule()
		require.LessOrEqual(t, probes.Swap(0), int32(128))
	}
	s.localWG.Wait()
	require.Equal(t, taskcommon.Finished, local.state)
	require.Equal(t, 1023, s.GetPendingTaskCount(taskcommon.Index))
	for _, id := range s.pendingTasks.TaskIDs() {
		require.Zero(t, unwrapScheduledTask(s.pendingTasks.Get(id)).(*probedBuild).prices)
	}
}

func TestIndexAdmissionBusyPendingBuild(t *testing.T) {
	s, limit := admissionScheduler(t)
	limit(1)
	first, waiting := newBuild(1), newBuild(2)
	first.state = taskcommon.InProgress
	s.Enqueue(first)
	s.Enqueue(waiting)
	s.mu.Lock(2)
	defer s.mu.Unlock(2)
	done := make(chan struct{})
	go func() { s.schedule(); close(done) }()
	select {
	case <-done:
		require.Zero(t, waiting.prices)
	case <-time.After(time.Second):
		t.Fatal("capped round waited for a pending build's key lock")
	}
}

func TestIndexAdmissionMidRoundLimitChange(t *testing.T) {
	s, limit := admissionScheduler(t)
	limit(2)
	running, waiting, other := newBuild(1), newBuild(2), newBuild(3)
	running.state = taskcommon.InProgress
	other.kind = taskcommon.Compaction
	s.Enqueue(running)
	s.Enqueue(waiting)
	s.Enqueue(other)

	// QuerySlot runs after the round's initial cap check but before reserve.
	cluster := session.NewMockCluster(t)
	cluster.EXPECT().QuerySlot().RunAndReturn(func() map[int64]*session.WorkerSlots {
		limit(1)
		return map[int64]*session.WorkerSlots{1: {AvailableSlots: 1}}
	}).Once()
	original := s.cluster
	s.cluster = cluster
	s.schedule()
	s.cluster = original

	require.Equal(t, 1, s.GetPendingTaskCount(taskcommon.Index))
	require.NotNil(t, s.pendingTasks.Get(waiting.id))
	require.Zero(t, waiting.prices)
	require.Zero(t, waiting.creates)
	require.Equal(t, 1, other.creates)
	s.RemoveTask(running.id)
	s.schedule()
	require.Equal(t, 1, waiting.creates)
	require.Zero(t, s.pendingTasks.TaskCount())
}

func TestIndexAdmissionBlockedWorkerAndIndex(t *testing.T) {
	s, limit := admissionScheduler(t)
	limit(1)
	running, waiting, head := newBuild(1), newBuild(2), newBuild(3)
	running.state = taskcommon.InProgress
	head.kind = taskcommon.Compaction
	s.Enqueue(running)
	s.Enqueue(waiting)
	s.Enqueue(head)
	local := &probedBuild{admissionTask: newBuild(4), probes: new(atomic.Int32), local: true}
	local.kind = taskcommon.Stats
	s.Enqueue(local)

	// These builds became terminal while still in the capped heap.
	for i, state := range []taskcommon.State{taskcommon.None, taskcommon.Finished, taskcommon.Failed} {
		build := newBuild(int64(5 + i))
		s.Enqueue(build)
		build.state = state
	}
	cluster := session.NewMockCluster(t)
	cluster.EXPECT().QuerySlot().Return(nil).Once()
	s.cluster = cluster
	s.schedule()
	s.localWG.Wait()

	require.ElementsMatch(t, []int64{waiting.id, head.id}, s.pendingTasks.TaskIDs())
	require.Equal(t, taskcommon.Finished, local.state)
	require.False(t, s.tasks.Contain(local.id))
	for id := int64(5); id <= 7; id++ {
		require.False(t, s.tasks.Contain(id))
	}
	require.True(t, s.indexSlots.blocked())
	require.Zero(t, waiting.prices)
	require.Zero(t, head.creates)
}

func TestIndexAdmissionQueueTimeMetrics(t *testing.T) {
	s, limit := admissionScheduler(t)
	limit(2)
	logs := mlog.CaptureGlobalLogs(t, &mlog.Config{Level: "warn", Format: "json"})
	first, second := newBuild(1), newBuild(2)
	first.state, second.state = taskcommon.InProgress, taskcommon.InProgress
	s.Enqueue(first)
	s.Enqueue(second)
	now := time.Now()
	for id := int64(3); id <= 12; id++ {
		build := newBuild(id)
		s.Enqueue(build)
		queueTime := now.Add(-time.Duration(id) * time.Hour)
		build.SetTaskTime(taskcommon.TimeQueue, queueTime)
		s.metrics.trackPending(id, taskcommon.Index, taskcommon.Init, queueTime)
	}
	s.Enqueue(newBuild(13)) // Below the slow threshold.
	const warning = "task queueing time is too long"
	startTime := now.Add(-time.Hour)
	first.SetTaskTime(taskcommon.TimeStart, startTime)
	s.metrics.trackRunning(first.id, taskcommon.Index, taskcommon.InProgress, startTime)
	s.updateTaskTimeMetrics()
	require.NotContains(t, logs.String(), warning)
	require.Contains(t, logs.String(), "task running time is too long")

	// A check just freed a slot and the next schedule tick has not refilled it.
	first.query = func() taskcommon.State { return taskcommon.Finished }
	s.check()
	require.False(t, s.indexSlots.blocked())
	s.updateTaskTimeMetrics()
	output := logs.String()
	require.Equal(t, 1, strings.Count(output, warning))
	require.Contains(t, output, `"oldestTaskID":12`)
	require.Contains(t, output, `"queueLen":11`)
	pending := metrics.TaskNumInGlobalScheduler.WithLabelValues(taskcommon.Index, taskcommon.Init.String())
	require.Equal(t, float64(11), testutil.ToFloat64(pending))

	// Other queues get their own warning even when the index cap is full.
	limit(1)
	for id := int64(14); id <= 15; id++ {
		other := newBuild(id)
		other.kind = taskcommon.Compaction
		s.Enqueue(other)
		queueTime := now.Add(-time.Hour)
		other.SetTaskTime(taskcommon.TimeQueue, queueTime)
		s.metrics.trackPending(id, taskcommon.Compaction, taskcommon.Init, queueTime)
	}
	s.updateTaskTimeMetrics()
	latest := strings.TrimPrefix(logs.String(), output)
	require.Equal(t, 1, strings.Count(latest, warning))
	require.Contains(t, latest, `"taskType":"Compaction"`)
	require.Contains(t, latest, `"queueLen":2`)
}
