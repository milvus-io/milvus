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
	"sync"

	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type TaskManager interface {
	Add(task Task)
	AddCopySegment(task Task, version int64) error
	DropCopySegment(taskID, version int64) error
	Update(taskID int64, actions ...UpdateAction)
	Get(taskID int64) Task
	GetBy(filters ...TaskFilter) []Task
	Remove(taskID int64)
}

type taskManager struct {
	mu                  sync.RWMutex // guards tasks and droppedCopyVersions
	droppedCopyVersions map[int64]int64
	tasks               map[int64]Task
}

func NewTaskManager() TaskManager {
	return &taskManager{
		tasks:               make(map[int64]Task),
		droppedCopyVersions: make(map[int64]int64),
	}
}

func (m *taskManager) Add(task Task) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.tasks[task.GetTaskID()]; ok {
		mlog.Warn(context.TODO(), "duplicated task", WrapLogFields(task)...)
		return
	}
	m.tasks[task.GetTaskID()] = task
}

func (m *taskManager) Update(taskID int64, actions ...UpdateAction) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if task, ok := m.tasks[taskID]; ok {
		// Canceled sibling readers cannot overwrite the first failure or revive the task.
		if task.GetState() == datapb.ImportTaskStateV2_Failed {
			return
		}
		updatedTask := task.Clone()
		for _, action := range actions {
			action(updatedTask)
		}
		m.tasks[taskID] = updatedTask
	}
}

func (m *taskManager) Get(taskID int64) Task {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.tasks[taskID]
}

func (m *taskManager) GetBy(filters ...TaskFilter) []Task {
	m.mu.RLock()
	defer m.mu.RUnlock()
	ret := make([]Task, 0)
OUTER:
	for _, task := range m.tasks {
		for _, f := range filters {
			if !f(task) {
				continue OUTER
			}
		}
		ret = append(ret, task)
	}
	return ret
}

func (m *taskManager) Remove(taskID int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if task, ok := m.tasks[taskID]; ok {
		task.Cancel()
	}
	delete(m.tasks, taskID)
}

// AddCopySegment never replaces an attempt while it is executing or cleaning.
// A repeated Create for the same assignment is idempotent.
func (m *taskManager) AddCopySegment(task Task, version int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	id := task.GetTaskID()
	if version > 0 && version <= m.droppedCopyVersions[id] {
		return merr.WrapErrServiceNotReadyMsg("copy task %d version %d already dropped", id, version)
	}
	if existing := m.tasks[id]; existing != nil {
		resident, ok := existing.(*CopySegmentTask)
		if !ok || (version > 0 && resident.GetTaskVersion() != version) {
			return merr.WrapErrServiceNotReadyMsg("copy task %d already has a different attempt", id)
		}
		return nil
	}
	m.tasks[id] = task
	return nil
}

// DropCopySegment cancels and joins the exact attempt. Concurrent Drops share
// the attempt lock. A late Drop must never clean or remove its replacement.
func (m *taskManager) DropCopySegment(taskID, version int64) error {
	// Fence late registration even if Create timed out before Add. Never
	// hold the manager lock while joining workers or doing object I/O.
	m.mu.Lock()
	if version > m.droppedCopyVersions[taskID] {
		m.droppedCopyVersions[taskID] = version
	}
	task, ok := m.tasks[taskID].(*CopySegmentTask)
	m.mu.Unlock()
	if !ok || (version > 0 && task.GetTaskVersion() != version) {
		return nil
	}
	attempt := task.attempt
	attempt.mu.Lock()
	defer attempt.mu.Unlock()
	task.Cancel()
	if attempt.done != nil {
		<-attempt.done
	}
	// The last copy worker can publish additional files during cancellation.
	current, ok := m.Get(taskID).(*CopySegmentTask)
	if !ok || current.attempt != attempt {
		return nil
	}
	if current.GetState() != datapb.ImportTaskStateV2_Completed {
		// Get returns an immutable snapshot. Publish only unresolved keys
		// to the same attempt if a later Drop must resume cleanup.
		cleanup := current.Clone().(*CopySegmentTask)
		if err := cleanup.CleanupCopiedFiles(); err != nil {
			m.mu.Lock()
			if latest, ok := m.tasks[taskID].(*CopySegmentTask); ok && latest.attempt == attempt {
				updated := latest.Clone().(*CopySegmentTask)
				updated.copiedFiles = cleanup.copiedFiles
				m.tasks[taskID] = updated
			}
			m.mu.Unlock()
			return err
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if latest, ok := m.tasks[taskID].(*CopySegmentTask); ok && latest.attempt == attempt {
		delete(m.tasks, taskID)
	}
	return nil
}
