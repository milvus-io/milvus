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

package importv2

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/samber/lo"

	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
)

type Scheduler interface {
	Start()
	Slots() int64
	Resource() taskcommon.Resource
	Close()
}

type taskExecution struct {
	attempt    *copyAttempt
	slots      int64
	resource   taskcommon.Resource
	submitting bool
	futures    []*conc.Future[any]
}

type scheduler struct {
	manager TaskManager

	mu         sync.Mutex
	executions map[int64]*taskExecution

	// submitMu allows only one goroutine to submit tasks at a time.
	submitMu sync.Mutex

	closeOnce sync.Once
	closeChan chan struct{}
}

func allDone(fs []*conc.Future[any]) bool {
	return lo.EveryBy(fs, func(f *conc.Future[any]) bool { return f.Done() })
}

func NewScheduler(manager TaskManager) Scheduler {
	return &scheduler{
		manager:    manager,
		executions: make(map[int64]*taskExecution),
		closeChan:  make(chan struct{}),
	}
}

func (s *scheduler) Start() {
	mlog.Info(context.TODO(), "start import scheduler")

	var (
		exeTicker = time.NewTicker(1 * time.Second)
		logTicker = time.NewTicker(10 * time.Minute)
	)
	defer exeTicker.Stop()
	defer logTicker.Stop()

	for {
		select {
		case <-s.closeChan:
			mlog.Info(context.TODO(), "import scheduler exited")
			return
		case <-exeTicker.C:
			s.scheduleTasks()
			s.collectCompletedTasks()
		case <-logTicker.C:
			LogStats(s.manager)
		}
	}
}

func (s *scheduler) scheduleTasks() {
	if !s.submitMu.TryLock() {
		return
	}

	tasks := s.manager.GetBy(WithStates(datapb.ImportTaskStateV2_Pending))
	sort.Slice(tasks, func(i, j int) bool {
		return tasks[i].GetTaskID() < tasks[j].GetTaskID()
	})

	if len(tasks) == 0 {
		s.submitMu.Unlock()
		return
	}

	taskIDs := lo.Map(tasks, func(t Task, _ int) int64 {
		return t.GetTaskID()
	})
	mlog.Info(context.TODO(), "processing tasks...", mlog.Int64s("taskIDs", taskIDs))

	go func() {
		defer s.submitMu.Unlock()

		for _, task := range tasks {
			// Execute can block submitting files. Keep the booking even if the
			// manager removes the task while submission or cleanup is in flight.
			id := task.GetTaskID()
			s.mu.Lock()
			if s.executions[id] != nil || s.manager.Get(id) != task {
				s.mu.Unlock()
				continue
			}
			run := &taskExecution{slots: task.GetSlots(), resource: task.GetResource(), submitting: true}
			if copyTask, ok := task.(*CopySegmentTask); ok {
				run.attempt = copyTask.attempt
			}
			s.executions[id] = run
			s.mu.Unlock()

			fs := task.Execute()
			s.mu.Lock()
			run.futures = fs
			run.submitting = false
			s.mu.Unlock()
		}
	}()
}

func (s *scheduler) collectCompletedTasks() {
	s.mu.Lock()
	defer s.mu.Unlock()

	for taskID, run := range s.executions {
		if run.submitting || !allDone(run.futures) {
			continue
		}
		delete(s.executions, taskID)
		task := s.manager.Get(taskID)
		if task == nil || task.GetState() == datapb.ImportTaskStateV2_Failed {
			if task != nil {
				mlog.Warn(context.TODO(), "preimport/import failed", WrapLogFields(task, mlog.String("reason", task.GetReason()))...)
			}
			continue
		}
		if err := conc.AwaitAll(run.futures...); err != nil {
			mlog.Warn(context.TODO(), "preimport/import failed", WrapLogFields(task, mlog.Err(err))...)
			continue
		}
		s.manager.Update(taskID, func(current Task) {
			// A dropped attempt may still have a completed scheduler booking.
			if copyTask, ok := current.(*CopySegmentTask); ok && (copyTask.attempt != run.attempt || copyTask.ctx.Err() != nil) {
				return
			}
			UpdateState(datapb.ImportTaskStateV2_Completed)(current)
		})
		mlog.Info(context.TODO(), "preimport/import done", mlog.FieldTaskID(taskID))
	}
}

// Count each task once, from admission until its last future returns.
func (s *scheduler) usage() (int64, taskcommon.Resource) {
	s.mu.Lock()
	defer s.mu.Unlock()

	var slots int64
	var used taskcommon.Resource
	for _, run := range s.executions {
		slots += run.slots
		used = used.Add(run.resource)
	}
	for _, task := range s.manager.GetBy(WithStates(datapb.ImportTaskStateV2_Pending, datapb.ImportTaskStateV2_InProgress)) {
		if s.executions[task.GetTaskID()] == nil {
			slots += task.GetSlots()
			used = used.Add(task.GetResource())
		}
	}
	return slots, used
}

func (s *scheduler) Slots() int64 {
	slots, _ := s.usage()
	return slots
}

func (s *scheduler) Resource() taskcommon.Resource {
	_, used := s.usage()
	used.Memory = max(used.Memory, GetMemoryAllocator().Used())
	return used
}

func (s *scheduler) Close() {
	s.closeOnce.Do(func() {
		close(s.closeChan)
	})
}
