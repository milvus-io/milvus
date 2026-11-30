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
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/proxy/taskmodel"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type queryLoopTestTask struct {
	*mockDqlTask
	subTask bool
	execute func(context.Context) error
}

func (t *queryLoopTestTask) IsSubTask() bool {
	return t.subTask
}

func (t *queryLoopTestTask) Execute(ctx context.Context) error {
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
