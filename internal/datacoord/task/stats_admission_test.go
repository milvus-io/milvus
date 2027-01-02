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
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func newStatsAdmissionTask(id int64) *admissionTask {
	return &admissionTask{id: id, kind: taskcommon.Stats, state: taskcommon.Init}
}

func statsAdmissionScheduler(t *testing.T) (*globalTaskScheduler, func(int)) {
	t.Helper()
	pt := paramtable.Get()
	key := pt.DataCoordCfg.MaxInProgressStatsTasks.Key
	t.Cleanup(func() { pt.Reset(key) })
	cluster := session.NewMockCluster(t)
	cluster.EXPECT().QuerySlot().RunAndReturn(func() map[int64]*session.WorkerSlots {
		return map[int64]*session.WorkerSlots{1: {AvailableSlots: 100}}
	}).Maybe()
	s := NewGlobalTaskScheduler(context.Background(), cluster).(*globalTaskScheduler)
	t.Cleanup(s.Stop)
	return s, func(n int) { require.NoError(t, pt.Save(key, fmt.Sprint(n))) }
}

func newTypedPublicationTestTask(t *testing.T, id int64, kind taskcommon.Type) *publicationTestTask {
	t.Helper()
	p := &publicationTestTask{MockTask: NewMockTask(t), state: taskcommon.InProgress}
	p.EXPECT().GetTaskID().Return(id)
	p.EXPECT().GetTaskType().Return(kind)
	p.EXPECT().GetTaskState().RunAndReturn(func() taskcommon.State { return p.state })
	p.EXPECT().SetTaskTime(mock.Anything, mock.Anything).Return()
	return p
}

func TestStatsAdmissionHotUpdate(t *testing.T) {
	s, limit := statsAdmissionScheduler(t)
	for id := int64(1); id <= 4; id++ {
		s.Enqueue(newStatsAdmissionTask(id))
	}
	s.schedule()
	require.Equal(t, 4, s.runningTasks.Len(), "default limit 512 admits 4 tasks")
	limit(2)
	for id := int64(5); id <= 10; id++ {
		s.Enqueue(newStatsAdmissionTask(id))
	}
	s.schedule()
	require.Equal(t, 4, s.runningTasks.Len(), "lowering the cap does not cancel running stats tasks")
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
	s.Enqueue(newStatsAdmissionTask(11))
	s.schedule()
	require.Equal(t, 8, s.runningTasks.Len())
}

func TestStatsAdmissionRecovery(t *testing.T) {
	s, limit := statsAdmissionScheduler(t)
	limit(1)
	finish := s.BeginRecovery(taskcommon.Stats)
	waiting := newStatsAdmissionTask(1)
	s.Enqueue(waiting)
	s.schedule()
	require.Zero(t, waiting.prices)
	first, second := newStatsAdmissionTask(2), newStatsAdmissionTask(3)
	first.state, second.state = taskcommon.InProgress, taskcommon.InProgress
	s.Enqueue(first)
	s.Enqueue(first)
	s.Enqueue(second)
	finish()
	finish() // idempotent release
	s.schedule()
	s.check()
	require.Equal(t, 1, first.queries)
	require.Equal(t, 1, second.queries)
	require.Zero(t, waiting.creates)
	s.RemoveTask(2)
	s.schedule()
	require.Zero(t, waiting.creates, "still at cap with second task running")
	second.query = func() taskcommon.State { return taskcommon.Finished }
	s.nextChecks.Remove(3)
	s.check()
	s.schedule()
	require.Equal(t, 1, waiting.creates)
	require.Equal(t, 1, second.drops)
}

func TestStatsAdmissionReleases(t *testing.T) {
	for _, action := range []string{"remove", "abort", "finalize"} {
		t.Run(action, func(t *testing.T) {
			s, limit := statsAdmissionScheduler(t)
			limit(1)
			first, next := newStatsAdmissionTask(1), newStatsAdmissionTask(2)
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
			require.False(t, s.statsSlots.blocked())
			s.schedule()
			require.Equal(t, 1, next.creates)
			remove()
			require.True(t, s.statsSlots.blocked(), "duplicate removal cannot free another stats task")
			if action == "abort" {
				require.Equal(t, 1, first.drops)
			}
		})
	}
}

func TestStatsAdmissionQueryAndCreateRollback(t *testing.T) {
	for _, state := range []taskcommon.State{taskcommon.None, taskcommon.Failed, taskcommon.Finished, taskcommon.Init, taskcommon.Retry} {
		t.Run("query/"+state.String(), func(t *testing.T) {
			s, limit := statsAdmissionScheduler(t)
			limit(1)
			first, next := newStatsAdmissionTask(1), newStatsAdmissionTask(2)
			first.query = func() taskcommon.State { return state }
			s.Enqueue(first)
			s.Enqueue(next)
			s.schedule()
			s.check()
			require.False(t, s.statsSlots.blocked())
			s.schedule()
			require.Equal(t, 1, next.creates)
		})
		t.Run("create/"+state.String(), func(t *testing.T) {
			s, limit := statsAdmissionScheduler(t)
			limit(1)
			first := newStatsAdmissionTask(1)
			first.create = func() taskcommon.State { return state }
			s.Enqueue(first)
			s.schedule()
			require.False(t, s.statsSlots.blocked())
			second := newStatsAdmissionTask(2)
			s.Enqueue(second)
			s.schedule()
			require.Equal(t, 1, second.creates)
		})
	}
	t.Run("placement and pool rejection", func(t *testing.T) {
		s, limit := statsAdmissionScheduler(t)
		limit(1)
		cluster := session.NewMockCluster(t)
		cluster.EXPECT().QuerySlot().Return(nil).Once()
		original := s.cluster
		s.cluster = cluster
		first := newStatsAdmissionTask(1)
		s.Enqueue(first)
		s.schedule()
		require.False(t, s.statsSlots.blocked())
		s.cluster = original
		s.execPool.Release()
		s.schedule()
		require.False(t, s.statsSlots.blocked())
		s.execPool = conc.NewPool[struct{}](1)
		defer s.execPool.Release()
		s.schedule()
		require.Equal(t, 1, first.creates)
	})
}

func TestStatsAdmissionConcurrentReservations(t *testing.T) {
	s, limit := statsAdmissionScheduler(t)
	const capacity = 3
	limit(capacity)
	var started atomic.Int32
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	for id := int64(1); id <= 20; id++ {
		st := newStatsAdmissionTask(id)
		st.create = func() taskcommon.State {
			started.Add(1)
			<-release
			return taskcommon.InProgress
		}
		s.Enqueue(st)
	}
	done := make(chan struct{})
	go func() { s.schedule(); close(done) }()
	require.Eventually(t, func() bool { return started.Load() >= capacity }, time.Second, time.Millisecond)
	s.schedule()
	assert.Zero(t, s.runningTasks.Len())
	unblock()
	<-done
	require.EqualValues(t, capacity, started.Load())
	require.Equal(t, 20-capacity, s.pendingTasks.TaskCount())
}

func TestStatsAdmissionBypassesBacklogAndIndependentFromIndex(t *testing.T) {
	s, statsLimit := statsAdmissionScheduler(t)
	pt := paramtable.Get()
	indexKey := pt.DataCoordCfg.MaxInProgressIndexTasks.Key
	t.Cleanup(func() { pt.Reset(indexKey) })
	require.NoError(t, pt.Save(indexKey, "2"))
	statsLimit(1)

	cluster := session.NewMockCluster(t)
	cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{1: {AvailableSlots: 10}}).Once()
	s.cluster = cluster

	head := newStatsAdmissionTask(1)
	s.Enqueue(head)
	var probes atomic.Int32
	for id := int64(2); id <= 1024; id++ {
		s.Enqueue(&probedBuild{admissionTask: newStatsAdmissionTask(id), probes: &probes})
	}
	local := &probedBuild{admissionTask: newStatsAdmissionTask(1025), probes: &probes, local: true}
	s.Enqueue(local)

	// Index, Compaction, Import, and Analyze must all bypass the 1024 capped Stats backlog.
	for i, kind := range []taskcommon.Type{taskcommon.Index, taskcommon.Index, taskcommon.Compaction, taskcommon.Import, taskcommon.Analyze} {
		other := newBuild(int64(2000 + i))
		other.kind = kind
		s.Enqueue(other)
	}
	// A third index task sits behind index cap=2.
	thirdIndex := newBuild(2010)
	s.Enqueue(thirdIndex)

	s.schedule()
	require.EqualValues(t, 128, probes.Swap(0), "first capped stats round must inspect only one window")
	require.Equal(t, 1, head.creates)
	// 1 stats + 2 index + 3 other = 6 running
	require.Equal(t, 6, s.runningTasks.Len())
	require.Equal(t, 1, s.GetPendingTaskCount(taskcommon.Index))
	require.GreaterOrEqual(t, s.GetPendingTaskCount(taskcommon.Stats), 1023)
	require.True(t, s.statsSlots.blocked())
	require.True(t, s.indexSlots.blocked())

	// Rotate through remaining windows so the local CoordinatorTask in stats heap retires.
	for round := 0; round < 10; round++ {
		s.schedule()
		require.LessOrEqual(t, probes.Swap(0), int32(128))
	}
	s.localWG.Wait()
	require.Equal(t, taskcommon.Finished, local.state)
	require.Equal(t, 1023, s.GetPendingTaskCount(taskcommon.Stats))
	require.Zero(t, thirdIndex.prices)
}

func TestStatsAdmissionQueueTimeMetrics(t *testing.T) {
	s, limit := statsAdmissionScheduler(t)
	limit(1)
	logs := mlog.CaptureGlobalLogs(t, &mlog.Config{Level: "warn", Format: "json"})
	running := newStatsAdmissionTask(1)
	running.state = taskcommon.InProgress
	s.Enqueue(running)
	now := time.Now()
	for id := int64(2); id <= 5; id++ {
		waiting := newStatsAdmissionTask(id)
		s.Enqueue(waiting)
		waiting.SetTaskTime(taskcommon.TimeQueue, now.Add(-time.Hour))
	}
	const warning = "task queueing time is too long"
	s.updateTaskTimeMetrics()
	require.NotContains(t, logs.String(), warning)
	pending := metrics.TaskNumInGlobalScheduler.WithLabelValues(taskcommon.Stats, taskcommon.Init.String())
	require.Equal(t, float64(4), testutil.ToFloat64(pending))

	limit(0)
	s.updateTaskTimeMetrics()
	require.Equal(t, 1, strings.Count(logs.String(), warning))
	require.Contains(t, logs.String(), `"taskType":"Stats"`)
}

func TestGlobalScheduler_PublicationLaneIsolationAndManifestSem(t *testing.T) {
	t.Run("stats saturation does not block index or compaction", func(t *testing.T) {
		s := NewGlobalTaskScheduler(t.Context(), session.NewMockCluster(t)).(*globalTaskScheduler)
		defer s.Stop()
		s.statsPublish.slots = make(chan struct{}, 2)
		s.statsPublish.sem = make(chan struct{}, 1)
		s.indexPublish.slots = make(chan struct{}, 2)
		s.queryPollInterval = 0

		entered := make(chan struct{})
		var enteredOnce sync.Once
		signalEntered := func() { enteredOnce.Do(func() { close(entered) }) }
		blocked, release := context.WithCancel(t.Context())
		defer release()

		// Two stats tasks saturate statsPublish.slots (2) and statsPublish.sem (1).
		// Either st1 or st2 may win the sole sem slot first, so both signal entered.
		st1 := newTypedPublicationTestTask(t, 1, taskcommon.Stats)
		st1.publish = func() {
			signalEntered()
			<-blocked.Done()
			st1.state = taskcommon.Finished
		}
		st1.EXPECT().DropTaskOnWorker(s.cluster).Return().Once()
		st2 := newTypedPublicationTestTask(t, 2, taskcommon.Stats)
		st2.publish = func() {
			signalEntered()
			<-blocked.Done()
			st2.state = taskcommon.Finished
		}
		st2.EXPECT().DropTaskOnWorker(s.cluster).Return().Once()
		st3 := newTypedPublicationTestTask(t, 3, taskcommon.Stats)
		st3.publish = func() { st3.state = taskcommon.Finished }
		st3.EXPECT().DropTaskOnWorker(s.cluster).Return().Once()

		s.Enqueue(st1)
		s.Enqueue(st2)
		s.Enqueue(st3)
		checkPublicationRound(t, func() {
			r1, _ := s.runningTasks.Get(1)
			r2, _ := s.runningTasks.Get(2)
			r3, _ := s.runningTasks.Get(3)
			s.checkTasks([]Task{r1, r2, r3})
		})
		awaitSchedulerSignal(t, entered)
		require.Len(t, s.statsPublish.slots, 2)
		require.Equal(t, int64(3), s.statsPublish.resumeCheckID)
		require.Zero(t, st3.queries)

		// Meanwhile, Index and Compaction tasks must still poll and publish freely.
		idx := newTypedPublicationTestTask(t, 10, taskcommon.Index)
		idxDone := make(chan struct{})
		idx.publish = func() {
			idx.state = taskcommon.Finished
			close(idxDone)
		}
		idx.EXPECT().DropTaskOnWorker(s.cluster).Return().Once()
		comp := NewMockTask(t)
		comp.EXPECT().GetTaskID().Return(20)
		comp.EXPECT().GetTaskType().Return(taskcommon.Compaction)
		comp.EXPECT().GetTaskState().Return(taskcommon.InProgress)
		comp.EXPECT().SetTaskTime(mock.Anything, mock.Anything).Return()
		comp.EXPECT().QueryTaskOnWorker(s.cluster).Return().Once()

		s.Enqueue(idx)
		s.Enqueue(comp)
		checkPublicationRound(t, s.check)
		awaitSchedulerSignal(t, idxDone)
		require.Equal(t, 1, idx.queries)
		require.Eventually(t, func() bool { return !s.tasks.Contain(10) }, time.Second, time.Millisecond)

		release()
		s.publishWG.Wait()
		require.Empty(t, s.statsPublish.slots)
		require.Empty(t, s.statsPublish.sem)

		// Next round resumes from st3.
		s.RemoveTask(20)
		checkPublicationRound(t, s.check)
		s.publishWG.Wait()
		require.Equal(t, 1, st3.queries)
		require.False(t, s.tasks.Contain(3))
	})

	t.Run("index saturation does not block stats", func(t *testing.T) {
		s := NewGlobalTaskScheduler(t.Context(), session.NewMockCluster(t)).(*globalTaskScheduler)
		defer s.Stop()
		s.indexPublish.slots = make(chan struct{}, 1)
		s.statsPublish.slots = make(chan struct{}, 2)
		s.statsPublish.sem = make(chan struct{}, 2)
		s.queryPollInterval = 0

		entered := make(chan struct{})
		blocked, release := context.WithCancel(t.Context())
		defer release()

		idx1 := newTypedPublicationTestTask(t, 1, taskcommon.Index)
		idx1.publish = func() {
			close(entered)
			<-blocked.Done()
			idx1.state = taskcommon.Finished
		}
		idx1.EXPECT().DropTaskOnWorker(s.cluster).Return().Once()
		s.Enqueue(idx1)
		checkPublicationRound(t, s.check)
		awaitSchedulerSignal(t, entered)

		st := newTypedPublicationTestTask(t, 2, taskcommon.Stats)
		stDone := make(chan struct{})
		st.publish = func() {
			st.state = taskcommon.Finished
			close(stDone)
		}
		st.EXPECT().DropTaskOnWorker(s.cluster).Return().Once()
		s.Enqueue(st)
		checkPublicationRound(t, s.check)
		awaitSchedulerSignal(t, stDone)
		require.Equal(t, 1, st.queries)

		release()
		s.publishWG.Wait()
		require.Empty(t, s.indexPublish.slots)
		require.Empty(t, s.statsPublish.slots)
	})

	t.Run("statsPublish sem bounds concurrent executions and unblocks on Stop", func(t *testing.T) {
		s := NewGlobalTaskScheduler(t.Context(), session.NewMockCluster(t)).(*globalTaskScheduler)
		s.statsPublish.slots = make(chan struct{}, 8)
		s.statsPublish.sem = make(chan struct{}, 2)

		var inFlight, maxInFlight atomic.Int32
		twoEntered := make(chan struct{})
		release := make(chan struct{})
		var releaseOnce sync.Once
		unblock := func() { releaseOnce.Do(func() { close(release) }) }
		defer unblock()

		for id := int64(1); id <= 6; id++ {
			st := newTypedPublicationTestTask(t, id, taskcommon.Stats)
			st.publish = func() {
				cur := inFlight.Add(1)
				for {
					prev := maxInFlight.Load()
					if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
						break
					}
				}
				if cur == 2 {
					select {
					case <-twoEntered:
					default:
						close(twoEntered)
					}
				}
				<-release
				inFlight.Add(-1)
				st.state = taskcommon.InProgress
			}
			s.Enqueue(st)
		}

		checkPublicationRound(t, s.check)
		awaitSchedulerSignal(t, twoEntered)
		// Wait briefly to confirm no more than 2 enter publish() concurrently.
		time.Sleep(20 * time.Millisecond)
		require.EqualValues(t, 2, maxInFlight.Load())
		require.Len(t, s.statsPublish.slots, 6)
		require.Len(t, s.statsPublish.sem, 2)

		stopDone := make(chan struct{})
		go func() {
			defer close(stopDone)
			s.Stop()
		}()
		awaitSchedulerSignal(t, s.ctx.Done())

		// The 4 goroutines waiting on statsPublish.sem exit immediately on Stop,
		// freeing their slots while the 2 running publish() calls finish cleanly.
		require.Eventually(t, func() bool { return len(s.statsPublish.slots) == 2 }, time.Second, time.Millisecond)
		unblock()
		awaitSchedulerSignal(t, stopDone)
		require.Empty(t, s.statsPublish.slots)
		require.Empty(t, s.statsPublish.sem)
		for id := int64(1); id <= 6; id++ {
			require.True(t, s.mu.TryLock(id), "per-task lock leaked for task %d", id)
			s.mu.Unlock(id)
		}
	})
}

func TestGlobalScheduler_StatsPublicationRetryToInProgressReservesStatsSlot(t *testing.T) {
	s, limit := statsAdmissionScheduler(t)
	s.queryPollInterval = 0
	limit(1)

	recovered := newTypedPublicationTestTask(t, 1, taskcommon.Stats)
	recovered.state = taskcommon.Retry
	recovered.publish = func() {
		recovered.state = taskcommon.InProgress
	}
	s.Enqueue(recovered)
	require.False(t, s.statsSlots.blocked())

	checkPublicationRound(t, s.check)
	s.publishWG.Wait()
	require.True(t, s.statsSlots.blocked(), "Retry->InProgress transition must reserve a stats slot")

	next := newStatsAdmissionTask(2)
	s.Enqueue(next)
	s.schedule()
	require.Zero(t, next.creates)

	recovered.publish = func() {
		recovered.state = taskcommon.Finished
	}
	recovered.EXPECT().DropTaskOnWorker(s.cluster).Return().Once()
	checkPublicationRound(t, s.check)
	s.publishWG.Wait()
	require.False(t, s.tasks.Contain(1))
	require.False(t, s.statsSlots.blocked())

	s.schedule()
	require.Equal(t, 1, next.creates)
	require.True(t, s.statsSlots.blocked())
}

func TestGlobalScheduler_StatsSemQueueCanceledOnStopAndAdmittedDrains(t *testing.T) {
	s := NewGlobalTaskScheduler(t.Context(), session.NewMockCluster(t)).(*globalTaskScheduler)
	s.statsPublish.slots = make(chan struct{}, 4)
	s.statsPublish.sem = make(chan struct{}, 1)
	s.queryPollInterval = 0

	firstEntered := make(chan struct{})
	releaseFirst := make(chan struct{})
	var secondEntered atomic.Bool

	first := newTypedPublicationTestTask(t, 1, taskcommon.Stats)
	first.publish = func() {
		close(firstEntered)
		<-releaseFirst
		first.state = taskcommon.Finished
	}
	first.EXPECT().DropTaskOnWorker(s.cluster).Return().Once()

	second := newTypedPublicationTestTask(t, 2, taskcommon.Stats)
	second.publish = func() {
		secondEntered.Store(true)
		second.state = taskcommon.Finished
	}
	second.EXPECT().DropTaskOnWorker(s.cluster).Return().Maybe()

	s.Enqueue(first)
	checkPublicationRound(t, s.check)
	awaitSchedulerSignal(t, firstEntered)

	// Enqueue second stats task so its publication goroutine blocks waiting on statsPublish.sem (cap=1).
	s.Enqueue(second)
	checkPublicationRound(t, s.check)
	require.Eventually(t, func() bool {
		return len(s.statsPublish.slots) == 2 && len(s.statsPublish.sem) == 1
	}, time.Second, time.Millisecond)

	// Stop cancels the queued waiter on statsPublish.sem immediately while draining the already-admitted publication.
	stopDone := make(chan struct{})
	go func() {
		defer close(stopDone)
		s.Stop()
	}()
	require.Eventually(t, func() bool {
		return len(s.statsPublish.slots) == 1
	}, time.Second, time.Millisecond)
	require.False(t, secondEntered.Load(), "queued statsPublish.sem waiter must cancel on Stop without entering publish")

	close(releaseFirst)
	awaitSchedulerSignal(t, stopDone)
	require.Empty(t, s.statsPublish.slots)
	require.Empty(t, s.statsPublish.sem)
	second.AssertNotCalled(t, "DropTaskOnWorker", mock.Anything)
}

func TestStatsAdmissionPermanentPublishFailureUnblocksHealthyTask(t *testing.T) {
	for _, tc := range []struct {
		name            string
		simulatePublish func(bad *publicationTestTask)
	}{
		{
			name: "manifest_open_not_committed_permanent_releases_slot",
			simulatePublish: func(bad *publicationTestTask) {
				// Definitively uncommitted permanent error (e.g. manifest open
				// AccessDenied carrying ManifestNotCommitted + ErrLoonPermanent)
				// transitions the task to Failed.
				bad.state = taskcommon.Failed
			},
		},
		{
			name: "external_cleanup_failure_after_failed_state_still_releases_slot",
			simulatePublish: func(bad *publicationTestTask) {
				// JobStateFailed is persisted first; even if best-effort
				// post-failure external-table MultiRemove fails, the task stays
				// Failed so finishCheck releases the cap=1 stats slot.
				bad.state = taskcommon.Failed
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, limit := statsAdmissionScheduler(t)
			s.queryPollInterval = 0
			limit(1)

			bad := newTypedPublicationTestTask(t, 1, taskcommon.Stats)
			bad.publish = func() {
				tc.simulatePublish(bad)
			}
			bad.EXPECT().DropTaskOnWorker(s.cluster).Return().Once()
			s.Enqueue(bad)

			healthy := newStatsAdmissionTask(2)
			s.Enqueue(healthy)

			// Cap is full while bad is InProgress; healthy stays queued.
			s.schedule()
			require.Zero(t, healthy.creates)
			require.True(t, s.statsSlots.blocked())

			// Async publication marks bad Failed -> finishCheck drops worker task and releases slot.
			checkPublicationRound(t, s.check)
			s.publishWG.Wait()
			require.False(t, s.tasks.Contain(1))
			require.False(t, s.statsSlots.blocked())

			// Healthy task is immediately admitted and finishes cleanly.
			s.schedule()
			require.Equal(t, 1, healthy.creates)
			require.True(t, s.statsSlots.blocked())
			healthy.query = func() taskcommon.State { return taskcommon.Finished }
			s.check()
			require.False(t, s.tasks.Contain(2))
			require.False(t, s.statsSlots.blocked())
		})
	}
}

type deferredReconcileTestTask struct {
	*publicationTestTask
	deferred     atomic.Bool
	onRemoved    func()
	removedCalls atomic.Int32
}

var _ DeferredReconcileTask = (*deferredReconcileTestTask)(nil)

func (d *deferredReconcileTestTask) ShouldDeferReconcile() bool {
	return d.deferred.Load()
}

func (d *deferredReconcileTestTask) OnDeferredReconcileRemoved() {
	d.removedCalls.Add(1)
	if d.onRemoved != nil {
		d.onRemoved()
	}
}

func TestGlobalScheduler_DeferredReconcileReleasesSlotWithoutDropStats(t *testing.T) {
	s, limit := statsAdmissionScheduler(t)
	s.queryPollInterval = 0
	limit(1)

	bad := &deferredReconcileTestTask{
		publicationTestTask: newTypedPublicationTestTask(t, 1, taskcommon.Stats),
	}
	var observedRemovedFromScheduler atomic.Bool
	bad.onRemoved = func() {
		observedRemovedFromScheduler.Store(!s.tasks.Contain(1) && !s.statsSlots.blocked())
	}
	bad.publish = func() {
		// Keep InProgress while handing off to deferred reconciler.
		bad.state = taskcommon.InProgress
		bad.deferred.Store(true)
	}
	s.Enqueue(bad)

	healthy := newStatsAdmissionTask(2)
	s.Enqueue(healthy)

	// Cap=1 is occupied by bad; healthy cannot dispatch yet.
	s.schedule()
	require.Zero(t, healthy.creates)
	require.True(t, s.statsSlots.blocked())

	// Publication sets deferredReconcile=true -> finishCheck removes task 1 and
	// releases statsSlots WITHOUT calling DropTaskOnWorker, then invokes OnDeferredReconcileRemoved.
	checkPublicationRound(t, s.check)
	s.publishWG.Wait()
	require.False(t, s.tasks.Contain(1))
	require.False(t, s.statsSlots.blocked())
	require.Equal(t, int32(1), bad.removedCalls.Load())
	require.True(t, observedRemovedFromScheduler.Load(), "OnDeferredReconcileRemoved must run after scheduler removal releases slot")
	bad.AssertNotCalled(t, "DropTaskOnWorker", mock.Anything)

	// Healthy task immediately acquires the freed cap=1 slot and finishes.
	s.schedule()
	require.Equal(t, 1, healthy.creates)
	healthy.query = func() taskcommon.State { return taskcommon.Finished }
	s.check()
	require.False(t, s.tasks.Contain(2))
	require.False(t, s.statsSlots.blocked())
}
