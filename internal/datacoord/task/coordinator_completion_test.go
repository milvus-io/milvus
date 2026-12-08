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
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/pkg/v2/taskcommon"
)

type coordinatorCompletionTestTask struct {
	*MockTask
	complete func(context.Context, session.Cluster) CoordinatorResult
}

func (*coordinatorCompletionTestTask) CanCompleteOnCoordinator() bool { return true }
func (task *coordinatorCompletionTestTask) CompleteOnCoordinator(ctx context.Context, cluster session.Cluster) CoordinatorResult {
	return task.complete(ctx, cluster)
}

func TestGlobalSchedulerCoordinatorCompletionWithoutWorkers(t *testing.T) {
	scheduler := NewGlobalTaskScheduler(context.Background(), nil).(*globalTaskScheduler)
	defer scheduler.Stop()
	attempts := 0
	base := NewMockTask(t)
	base.EXPECT().GetTaskID().Return(int64(1))
	local := &coordinatorCompletionTestTask{MockTask: base, complete: func(context.Context, session.Cluster) CoordinatorResult {
		attempts++
		if attempts == 1 {
			return LocalRetry
		}
		return LocalCompleted
	}}
	scheduler.pendingTasks.Push(local)
	scheduler.schedule()
	scheduler.wg.Wait()
	require.Equal(t, 1, attempts)
	require.Equal(t, local, scheduler.pendingTasks.Get(1), "failed cleanup must be scheduled again")
	scheduler.schedule()
	scheduler.wg.Wait()
	assert.Equal(t, 2, attempts)
	assert.Empty(t, scheduler.pendingTasks.TaskIDs())
	assert.Zero(t, scheduler.runningTasks.Len())
}

func TestGlobalSchedulerCoordinatorCompletionDoesNotBlockWorkerDispatch(t *testing.T) {
	cluster := session.NewMockCluster(t)
	cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{20: {NodeID: 20, AvailableSlots: 1}}).Once()
	scheduler := NewGlobalTaskScheduler(context.Background(), cluster).(*globalTaskScheduler)
	defer scheduler.Stop()
	entered, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	base := NewMockTask(t)
	base.EXPECT().GetTaskID().Return(int64(1))
	local := &coordinatorCompletionTestTask{MockTask: base, complete: func(ctx context.Context, got session.Cluster) CoordinatorResult {
		assert.Same(t, cluster, got)
		close(entered)
		select {
		case <-release:
		case <-ctx.Done():
		}
		return LocalCompleted
	}}
	scheduler.pendingTasks.Push(local)
	physical := NewMockTask(t)
	physical.EXPECT().GetTaskID().Return(int64(2))
	physical.EXPECT().GetTaskSlot().Return(int64(1))
	physical.EXPECT().GetTaskType().Return(taskcommon.Index)
	physical.EXPECT().SetTaskTime(mock.Anything, mock.Anything).Return()
	var state atomic.Int32
	state.Store(int32(taskcommon.Init))
	physical.EXPECT().GetTaskState().RunAndReturn(func() taskcommon.State { return taskcommon.State(state.Load()) })
	physical.EXPECT().CreateTaskOnWorker(int64(20), cluster).Run(func(int64, session.Cluster) { state.Store(int32(taskcommon.InProgress)) }).Once()
	scheduler.pendingTasks.Push(physical)
	scheduler.schedule()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("local completion did not start")
	}
	assert.True(t, scheduler.runningTasks.Contain(2), "physical dispatch continues while cleanup blocks")
	_, active := scheduler.localTasks.Load(int64(1))
	assert.True(t, active)
}

func TestGlobalSchedulerCoordinatorCompletionBoundsConcurrency(t *testing.T) {
	scheduler := NewGlobalTaskScheduler(context.Background(), nil).(*globalTaskScheduler)
	scheduler.localSlots = make(chan struct{}, 1)
	defer scheduler.Stop()
	release := make(chan struct{})
	defer close(release)
	for id := int64(1); id <= 2; id++ {
		base := NewMockTask(t)
		base.EXPECT().GetTaskID().Return(id)
		local := &coordinatorCompletionTestTask{MockTask: base, complete: func(ctx context.Context, cluster session.Cluster) CoordinatorResult {
			select {
			case <-release:
			case <-ctx.Done():
			}
			return LocalCompleted
		}}
		scheduler.pendingTasks.Push(local)
	}
	scheduler.schedule()
	assert.Equal(t, 1, len(scheduler.localSlots))
	assert.Len(t, scheduler.pendingTasks.TaskIDs(), 1, "excess cleanup remains pending without querying worker capacity")
}
