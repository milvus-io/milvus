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

package scheduler

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/proxy/taskmodel"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type queryLoopTestTask struct {
	*mockDqlTask
	subTask      bool
	preExecute   func()
	execute      func(context.Context) error
	executeCalls atomic.Int32
}

func (t *queryLoopTestTask) IsSubTask() bool {
	return t.subTask
}

func (t *queryLoopTestTask) PreExecute(ctx context.Context) error {
	if t.preExecute != nil {
		t.preExecute()
	}
	return t.mockDqlTask.PreExecute(ctx)
}

func (t *queryLoopTestTask) Execute(ctx context.Context) error {
	t.executeCalls.Add(1)
	if t.execute != nil {
		return t.execute(ctx)
	}
	return nil
}

func newSingleWorkerDQLScheduler(t *testing.T) *TaskScheduler {
	t.Helper()
	paramtable.Init()
	params := paramtable.Get()
	key := params.ProxyCfg.MaxTaskNum.Key
	previous := params.ProxyCfg.MaxTaskNum.GetValue()
	require.NoError(t, params.Save(key, "1"))
	t.Cleanup(func() { require.NoError(t, params.Save(key, previous)) })

	sched, err := NewTaskScheduler(t.Context(), newMockTsoAllocator())
	require.NoError(t, err)
	t.Cleanup(sched.Close)
	return sched
}

func dqlMetrics(sched *TaskScheduler) metricsinfo.TaskQueueMetrics {
	for _, metric := range sched.GetMetrics() {
		if metric.Type == "dql" {
			return metric
		}
	}
	return metricsinfo.TaskQueueMetrics{}
}

func TestTaskScheduler_NestedDQLMakesProgress(t *testing.T) {
	sched := newSingleWorkerDQLScheduler(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	// Leave room for a waiting Search and one nested task to exercise dispatch
	// independently of the admission limit.
	sched.DqQueue.SetMaxTaskNum(2)
	require.NoError(t, sched.Start())

	started := make(chan struct{})
	launchNested := make(chan struct{})
	executing := make(chan int64, 2)
	var parent *queryLoopTestTask
	parent = &queryLoopTestTask{
		mockDqlTask: newMockDqlTask(ctx),
		execute: func(ctx context.Context) error {
			close(started)
			select {
			case <-launchNested:
			case <-ctx.Done():
				return ctx.Err()
			}
			for _, name := range []string{taskmodel.QueryTaskName, "Highlight"} {
				var task *queryLoopTestTask
				task = &queryLoopTestTask{
					mockDqlTask: newMockDqlTask(ctx),
					subTask:     true,
					execute: func(context.Context) error {
						if got := sched.DqQueue.getTaskByReqID(parent.ID()); got != parent {
							return errors.New(fmt.Sprintf("parent lookup returned %v, want %v", got, parent))
						}
						if got := sched.DqQueue.getTaskByReqID(task.ID()); got != task {
							return errors.New(fmt.Sprintf("subtask lookup returned %v, want %v", got, task))
						}
						executing <- dqlMetrics(sched).ExecutingCount
						return nil
					},
				}
				task.name = name
				if err := sched.DqQueue.Enqueue(task); err != nil {
					return err
				}
				if err := task.WaitToFinish(); err != nil {
					return err
				}
			}
			return nil
		},
	}
	parent.name = taskmodel.SearchTaskName
	require.NoError(t, sched.DqQueue.Enqueue(parent))
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("Search did not start")
	}

	waiting := newMockDqlTask(ctx)
	waiting.name = taskmodel.SearchTaskName
	require.NoError(t, sched.DqQueue.Enqueue(waiting))
	close(launchNested)

	require.NoError(t, parent.WaitToFinish(), "Search waiting for requery and highlight must finish")
	require.NoError(t, waiting.WaitToFinish(), "waiting Search must also finish")
	require.Len(t, executing, 2)
	require.EqualValues(t, 2, <-executing, "count the Search and its running requery")
	require.EqualValues(t, 2, <-executing, "count the Search and its running highlight")
}

func TestTaskScheduler_NestedDQLAdmissionAndClear(t *testing.T) {
	sched := newSingleWorkerDQLScheduler(t)
	queue := sched.DqQueue
	search := newMockDqlTask(t.Context())
	search.name = taskmodel.SearchTaskName
	requery := &queryLoopTestTask{
		mockDqlTask: newMockDqlTask(t.Context()),
		subTask:     true,
	}
	requery.name = taskmodel.QueryTaskName
	highlight := &queryLoopTestTask{
		mockDqlTask: newMockDqlTask(t.Context()),
		subTask:     true,
	}
	highlight.name = "Highlight"

	require.NoError(t, queue.Enqueue(requery))
	require.False(t, queue.IsFull(), "a full nested queue must allow ordinary Search")
	require.NoError(t, queue.Enqueue(search))
	require.True(t, queue.IsFull())
	query := newMockDqlTask(t.Context())
	query.name = taskmodel.QueryTaskName
	require.ErrorIs(t, queue.Enqueue(query), merr.ErrServiceTooManyRequests)
	require.ErrorIs(t, queue.Enqueue(highlight), merr.ErrServiceTooManyRequests)
	require.Same(t, requery, queue.getTaskByReqID(requery.ID()))
	require.Same(t, search, queue.getTaskByReqID(search.ID()))
	require.EqualValues(t, 2, dqlMetrics(sched).PendingCount)
	queue.updateMetrics()
	pending := metrics.ProxyQueueTaskNum.WithLabelValues(paramtable.GetStringNodeID(), "dql", metrics.UnissuedIndexTaskLabel)
	require.EqualValues(t, 2, testutil.ToFloat64(pending))

	cleared := sched.ClearDQLQueue("query", "test")
	require.EqualValues(t, 1, cleared.QueuedCleared)
	require.ErrorIs(t, requery.WaitToFinish(), context.Canceled)
	require.True(t, queue.IsFull(), "clearing requery must leave the waiting Search")
	require.NoError(t, queue.Enqueue(highlight), "a full main queue must allow highlight")

	cleared = sched.ClearDQLQueue("all", "")
	require.EqualValues(t, 2, cleared.QueuedCleared)
	require.ErrorIs(t, search.WaitToFinish(), context.Canceled)
	require.ErrorIs(t, highlight.WaitToFinish(), context.Canceled)
	require.Zero(t, dqlMetrics(sched).PendingCount)
	require.Zero(t, testutil.ToFloat64(pending))
	require.False(t, queue.IsFull())
}

func TestTaskScheduler_ExecuteDQLWakesAllWorkers(t *testing.T) {
	const workers, capacity = 3, 4
	sched, err := NewTaskScheduler(t.Context(), newMockTsoAllocator(), WithExecuteDQLQueue(capacity, workers))
	require.NoError(t, err)
	t.Cleanup(sched.Close)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	release := make(chan struct{})
	releaseWorkers := sync.OnceFunc(func() { close(release) })
	defer releaseWorkers()
	started := make(chan struct{}, workers)
	var tasks []taskmodel.Task
	// Enqueue the burst before Start so the notifier has coalesced to one token.
	for range workers {
		task := &queryLoopTestTask{
			mockDqlTask: newMockDqlTask(ctx),
			preExecute: func() {
				started <- struct{}{}
				select {
				case <-release:
				case <-ctx.Done():
				}
			},
		}
		require.NoError(t, sched.ExecuteDQLQueue.Enqueue(task))
		tasks = append(tasks, task)
	}
	require.NoError(t, sched.Start())
	for range workers {
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal("coalesced notifications did not wake every available batch worker")
		}
	}
	for range capacity {
		task := newMockDqlTask(ctx)
		require.NoError(t, sched.ExecuteDQLQueue.Enqueue(task))
		tasks = append(tasks, task)
	}
	require.ErrorIs(t, sched.ExecuteDQLQueue.Enqueue(newMockDqlTask(ctx)), merr.ErrServiceTooManyRequests)
	queueMetrics := sched.GetMetrics()
	require.Len(t, queueMetrics, 5)
	var batchMetrics metricsinfo.TaskQueueMetrics
	for _, metric := range queueMetrics {
		if metric.Type == "execute_dql" {
			batchMetrics = metric
		}
	}
	require.Equal(t, "execute_dql", batchMetrics.Type)
	require.EqualValues(t, capacity, batchMetrics.PendingCount)
	require.EqualValues(t, workers, batchMetrics.ExecutingCount)
	releaseWorkers()
	for _, task := range tasks {
		require.NoError(t, task.WaitToFinish())
	}
}

func TestTaskScheduler_ExecuteDQLQueueConfig(t *testing.T) {
	params := paramtable.Get()
	key := params.ProxyCfg.ExecuteDQLMaxTaskNum.Key
	previous := params.ProxyCfg.ExecuteDQLMaxTaskNum.GetValue()
	t.Cleanup(func() { require.NoError(t, params.Save(key, previous)) })
	for _, tc := range []struct {
		value string
		want  int
	}{
		{"64", 64}, {"3", 3}, {"0", 64}, {"-1", 64}, {"invalid", 64}, {"9223372036854775808", 64},
	} {
		t.Run(tc.value, func(t *testing.T) {
			require.NoError(t, params.Save(key, tc.value))
			sched, err := NewTaskScheduler(t.Context(), newMockTsoAllocator())
			require.NoError(t, err)
			t.Cleanup(sched.Close)
			require.Equal(t, tc.want, sched.ExecuteDQLQueue.workers)
			require.EqualValues(t, tc.want, sched.ExecuteDQLQueue.GetMaxTaskNum())
			for range tc.want {
				require.NoError(t, sched.ExecuteDQLQueue.Enqueue(newMockDqlTask(t.Context())))
			}
			require.ErrorIs(t, sched.ExecuteDQLQueue.Enqueue(newMockDqlTask(t.Context())), merr.ErrServiceTooManyRequests)
		})
	}
	require.NoError(t, params.Save(key, "3"))
	sched, err := NewTaskScheduler(t.Context(), newMockTsoAllocator(), WithExecuteDQLQueue(2, 1))
	require.NoError(t, err)
	t.Cleanup(sched.Close)
	require.Equal(t, 1, sched.ExecuteDQLQueue.workers)
	require.EqualValues(t, 2, sched.ExecuteDQLQueue.GetMaxTaskNum())
}

func TestTaskScheduler_ExecuteDQLDispatchWithSaturatedDQL(t *testing.T) {
	params := paramtable.Get()
	key, previous := params.ProxyCfg.MaxTaskNum.Key, params.ProxyCfg.MaxTaskNum.GetValue()
	require.NoError(t, params.Save(key, "1"))
	t.Cleanup(func() { require.NoError(t, params.Save(key, previous)) })
	sched, err := NewTaskScheduler(t.Context(), newMockTsoAllocator(), WithExecuteDQLQueue(1, 1))
	require.NoError(t, err)
	t.Cleanup(sched.Close)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	release := make(chan struct{})
	releaseWorker := sync.OnceFunc(func() { close(release) })
	defer releaseWorker()
	started := make(chan struct{})
	search := &queryLoopTestTask{
		mockDqlTask: newMockDqlTask(ctx),
		preExecute: func() {
			close(started)
			select {
			case <-release:
			case <-ctx.Done():
			}
		},
	}
	require.NoError(t, sched.Start())
	require.NoError(t, sched.DqQueue.Enqueue(search))
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("Search did not occupy the DQL worker")
	}
	// The dispatcher pops this task and waits on the occupied main pool.
	waiting := newMockDqlTask(ctx)
	require.NoError(t, sched.DqQueue.Enqueue(waiting))
	require.Eventually(t, sched.DqQueue.utEmpty, time.Second, time.Millisecond)
	queued := newMockDqlTask(ctx)
	require.NoError(t, sched.DqQueue.Enqueue(queued))
	require.True(t, sched.DqQueue.IsFull())
	batch := &queryLoopTestTask{mockDqlTask: newMockDqlTask(ctx)}
	batch.name = "ExecuteDQLTask"
	require.NoError(t, sched.ExecuteDQLQueue.Enqueue(batch))
	require.NoError(t, batch.WaitToFinish(), "batch dispatch must not need the saturated DQL worker")
	require.EqualValues(t, 1, batch.executeCalls.Load())
	require.True(t, sched.DqQueue.IsFull(), "ordinary Search must still be blocked")
	releaseWorker()
	for _, task := range []taskmodel.Task{search, waiting, queued} {
		require.NoError(t, task.WaitToFinish())
	}
}

func TestTaskScheduler_DQLAdmissionTracking(t *testing.T) {
	sched, err := NewTaskScheduler(t.Context(), newMockTsoAllocator())
	require.NoError(t, err)
	t.Cleanup(sched.Close)
	// Fill both lanes without starting dispatchers so every task is rejected
	// by its actual admission queue, independently of worker timing.
	sched.DqQueue.SetMaxTaskNum(0)
	sched.DqQueue.subTasks.SetMaxTaskNum(0)
	ctx := t.Context()
	for _, msgType := range []commonpb.MsgType{commonpb.MsgType_Search, commonpb.MsgType_Retrieve, commonpb.MsgType_Undefined} {
		for _, subTask := range []bool{false, true} {
			t.Run(msgType.String()+"/subtask="+strconv.FormatBool(subTask), func(t *testing.T) {
				attemptCtx, rejected := WithDQLAdmissionTracking(ctx)
				task := &queryLoopTestTask{mockDqlTask: newMockDqlTask(attemptCtx), subTask: subTask}
				task.tType = msgType
				err := sched.DqQueue.Enqueue(task)
				require.ErrorIs(t, err, merr.ErrServiceTooManyRequests)
				require.True(t, IsAdmissionQueueFull(err))
				require.Equal(t, !subTask && msgType != commonpb.MsgType_Undefined, rejected.Load())
			})
		}
	}
}
