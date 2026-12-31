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

package bulkimport

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/hashicorp/golang-lru/v2/expirable"
	"github.com/samber/lo"

	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/json"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/util/importutilv2"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/lock"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// ImportEvent describes a committed job or task mutation in ImportMeta.
// Subscribers switch on the concrete event type (JobChangeEvent or
// TaskChangeEvent) so ImportMeta stays purely a storage layer without
// state-machine or scheduler rules.
type ImportEvent interface {
	isImportEvent()
}

// JobChangeEvent reports a committed job insert or update.
// Before is nil on AddJob.
type JobChangeEvent struct {
	Before ImportJob
	After  ImportJob
}

func (JobChangeEvent) isImportEvent() {}

// TaskChangeEvent reports a committed task insert or update.
// PrevState is None on AddTask; Job holds the owning job snapshot (nil if absent).
type TaskChangeEvent struct {
	PrevState datapb.ImportTaskStateV2
	Task      ImportTask
	Job       ImportJob
}

func (TaskChangeEvent) isImportEvent() {}

type ImportMeta interface {
	AddJob(ctx context.Context, job ImportJob) error
	UpdateJob(ctx context.Context, jobID int64, actions ...UpdateJobAction) error
	GetJob(ctx context.Context, jobID int64) ImportJob
	GetJobBy(ctx context.Context, filters ...ImportJobFilter) []ImportJob
	CountJobBy(ctx context.Context, filters ...ImportJobFilter) int
	RemoveJob(ctx context.Context, jobID int64) error
	HandleCommitVchannel(ctx context.Context, jobID int64, vchannel string, callback func() error) error

	AddTask(ctx context.Context, task ImportTask) error
	UpdateTask(ctx context.Context, taskID int64, actions ...UpdateAction) error
	GetTask(ctx context.Context, taskID int64) ImportTask
	GetTaskBy(ctx context.Context, filters ...ImportTaskFilter) []ImportTask
	GetTaskByJob(ctx context.Context, jobID int64, filters ...ImportTaskFilter) []ImportTask
	RemoveTask(ctx context.Context, taskID int64) error
	TaskStatsJSON(ctx context.Context) string

	Subscribe(fn func(ImportEvent)) func()
}

type importTasks struct {
	tasks          map[int64]ImportTask
	taskIDsByJobID map[int64]map[int64]struct{}
	taskStats      *expirable.LRU[int64, ImportTask]
}

func newImportTasks() *importTasks {
	return &importTasks{
		tasks:          make(map[int64]ImportTask),
		taskIDsByJobID: make(map[int64]map[int64]struct{}),
		taskStats:      expirable.NewLRU[UniqueID, ImportTask](512, nil, time.Minute*30),
	}
}

func (t *importTasks) get(taskID int64) ImportTask {
	ret, ok := t.tasks[taskID]
	if !ok {
		return nil
	}
	return ret
}

func (t *importTasks) add(task ImportTask) {
	taskID := task.GetTaskID()
	jobID := task.GetJobID()
	if oldTask, ok := t.tasks[taskID]; ok && oldTask.GetJobID() != jobID {
		t.removeFromJob(oldTask.GetJobID(), taskID)
	}
	t.tasks[taskID] = task
	if _, ok := t.taskIDsByJobID[jobID]; !ok {
		t.taskIDsByJobID[jobID] = make(map[int64]struct{})
	}
	t.taskIDsByJobID[jobID][taskID] = struct{}{}
	t.taskStats.Add(taskID, task)
}

func (t *importTasks) remove(taskID int64) {
	task, ok := t.tasks[taskID]
	if ok {
		delete(t.tasks, taskID)
		t.removeFromJob(task.GetJobID(), taskID)
		t.taskStats.Add(task.GetTaskID(), task)
	}
}

func (t *importTasks) removeFromJob(jobID, taskID int64) {
	taskIDs := t.taskIDsByJobID[jobID]
	delete(taskIDs, taskID)
	if len(taskIDs) == 0 {
		delete(t.taskIDsByJobID, jobID)
	}
}

func (t *importTasks) listTasks() []ImportTask {
	return lo.Values(t.tasks)
}

func (t *importTasks) listTasksByJob(jobID int64) []ImportTask {
	taskIDs := t.taskIDsByJobID[jobID]
	tasks := make([]ImportTask, 0, len(taskIDs))
	for taskID := range taskIDs {
		if task, ok := t.tasks[taskID]; ok {
			tasks = append(tasks, task)
		}
	}
	return tasks
}

func (t *importTasks) listTaskStats() []ImportTask {
	return t.taskStats.Values()
}

type jobIndexKey struct {
	version internalpb.ImportVersion
	state   internalpb.ImportJobState
}

type Meta struct {
	Mu      lock.RWMutex // guards in-memory Jobs, jobIndex, and tasks (never held across Catalog I/O)
	Jobs    map[int64]ImportJob
	tasks   *importTasks
	Catalog metastore.GenericCatalog

	// Composite pure-ID secondary index partitioned by (version, state) so
	// GetJobBy and CountJobBy skip retained terminal jobs and other versions.
	// Lookups always read the latest value from Jobs[id] so there is a single
	// source of truth.
	jobIndex map[jobIndexKey]typeutil.UniqueSet

	jobMu  *lock.KeyLock[int64]
	taskMu *lock.KeyLock[int64]

	listenersMu sync.RWMutex
	listeners   []*func(ImportEvent) // copy-on-write slice; pointer identity supports unsubscribe
}

func (m *Meta) Subscribe(fn func(ImportEvent)) func() {
	l := &fn
	m.listenersMu.Lock()
	m.listeners = append(slices.Clone(m.listeners), l)
	m.listenersMu.Unlock()

	return func() {
		m.listenersMu.Lock()
		if i := slices.Index(m.listeners, l); i >= 0 {
			m.listeners = slices.Delete(slices.Clone(m.listeners), i, i+1)
		}
		m.listenersMu.Unlock()
	}
}

func (m *Meta) notify(evt ImportEvent) {
	if evt == nil {
		return
	}
	m.listenersMu.RLock()
	listeners := m.listeners
	m.listenersMu.RUnlock()
	for _, l := range listeners {
		(*l)(evt)
	}
}

func (m *Meta) withJobLock(jobID int64, fn func() (ImportEvent, error)) error {
	evt, err := func() (ImportEvent, error) {
		m.jobMu.Lock(jobID)
		defer m.jobMu.Unlock(jobID)
		return fn()
	}()
	if evt != nil {
		m.notify(evt)
	}
	return err
}

func (m *Meta) withTaskLock(taskID int64, fn func() (ImportEvent, error)) error {
	evt, err := func() (ImportEvent, error) {
		m.taskMu.Lock(taskID)
		defer m.taskMu.Unlock(taskID)
		return fn()
	}()
	if evt != nil {
		m.notify(evt)
	}
	return err
}

func (m *Meta) indexJob(prev, curr ImportJob) {
	if prev != nil {
		oldKey := jobIndexKey{version: prev.GetVersion(), state: prev.GetState()}
		if curr != nil && oldKey == (jobIndexKey{version: curr.GetVersion(), state: curr.GetState()}) {
			return
		}
		if bucket := m.jobIndex[oldKey]; bucket != nil {
			bucket.Remove(prev.GetJobID())
			if bucket.Len() == 0 {
				delete(m.jobIndex, oldKey)
			}
		}
	}
	if curr == nil {
		return
	}
	newKey := jobIndexKey{version: curr.GetVersion(), state: curr.GetState()}
	bucket := m.jobIndex[newKey]
	if bucket == nil {
		bucket = typeutil.NewUniqueSet()
		m.jobIndex[newKey] = bucket
	}
	bucket.Insert(curr.GetJobID())
}

func normalizeImportVersion(jobVersion internalpb.ImportVersion) (internalpb.ImportVersion, error) {
	switch jobVersion {
	case internalpb.ImportVersion_ImportVersionUnspecified:
		return internalpb.ImportVersion_ImportVersionV2, nil
	case internalpb.ImportVersion_ImportVersionV2, internalpb.ImportVersion_ImportVersionV3:
		return jobVersion, nil
	default:
		return internalpb.ImportVersion_ImportVersionUnspecified, merr.WrapErrDataIntegrityMsg(
			"unsupported import job version %d; supported versions are %d and %d",
			jobVersion,
			internalpb.ImportVersion_ImportVersionV2,
			internalpb.ImportVersion_ImportVersionV3)
	}
}

// normalizeImportJobAutoCommit restores auto_commit for jobs persisted before
// the field existed. Every job created by the current code sets AutoCommit from
// IsAutoCommit(options), and manual-commit jobs carry auto_commit=false in
// options. A job written by an older release (e.g. 2.6, before 2PC import) has
// no auto_commit field, so it decodes as false and would otherwise sit in
// Uncommitted forever waiting for a CommitImport that its caller never sends.
// Terminal jobs are skipped: the unsupported-version envelope job is created
// Failed without persisting options, and AutoCommit no longer drives progress
// once a job is Completed or Failed.
func normalizeImportJobAutoCommit(ctx context.Context, job *datapb.ImportJob) {
	if job.GetAutoCommit() ||
		job.GetState() == internalpb.ImportJobState_Completed ||
		job.GetState() == internalpb.ImportJobState_Failed ||
		!importutilv2.IsAutoCommit(job.GetOptions()) {
		return
	}
	job.AutoCommit = true
	mlog.Info(ctx, "restored auto_commit for import job persisted without it",
		mlog.FieldJobID(job.GetJobID()), mlog.String("state", job.GetState().String()))
}

func NewImportMeta(ctx context.Context, catalog metastore.GenericCatalog, alloc allocator.Allocator, mt *meta.Meta) (ImportMeta, error) {
	tasks := newImportTasks()

	importMeta := &Meta{}
	restoredReshardTasks, err := metastore.ListValues[*datapb.ReshardTask](ctx, catalog, metastore.ReshardTaskType, nil)
	if err != nil {
		return nil, err
	}
	for _, task := range restoredReshardTasks {
		t := newReshardTask(task, importMeta, mt, alloc)
		tasks.add(t)
	}
	restoredImportTasksV3, err := metastore.ListValues[*datapb.ImportTaskV3](ctx, catalog, metastore.ImportTaskV3Type, nil)
	if err != nil {
		return nil, err
	}
	for _, task := range restoredImportTasksV3 {
		t := NewImportTaskV3(task, importMeta, mt, alloc)
		tasks.add(t)
	}
	restoredPreImportTaskV3s, err := metastore.ListValues[*datapb.PreImportTaskV3](ctx, catalog, metastore.PreImportTaskV3Type, nil)
	if err != nil {
		return nil, err
	}
	for _, task := range restoredPreImportTaskV3s {
		t := newPreImportTaskV3(task, importMeta)
		tasks.add(t)
	}

	restoredPreImportTasks, err := metastore.ListValues[*datapb.PreImportTask](ctx, catalog, metastore.PreImportTaskType, nil)
	if err != nil {
		return nil, err
	}
	restoredImportTasks, err := metastore.ListValues[*datapb.ImportTaskV2](ctx, catalog, metastore.ImportTaskType, nil)
	if err != nil {
		return nil, err
	}
	restoredJobs, err := metastore.ListValues[*datapb.ImportJob](ctx, catalog, metastore.ImportJobType, nil)
	if err != nil {
		return nil, err
	}

	for _, task := range restoredPreImportTasks {
		t := &PreImportTask{
			ImportMeta: importMeta,
			Tr:         newTaskRecorder("preimport task", task.GetCreatedTime()),
			times:      taskcommon.NewTimes(),
		}
		t.Task.Store(task)
		tasks.add(t)
	}
	for _, task := range restoredImportTasks {
		t := &Task{
			alloc:      alloc,
			meta:       mt,
			ImportMeta: importMeta,
			Tr:         newTaskRecorder("import task", task.GetCreatedTime()),
			times:      taskcommon.NewTimes(),
		}
		t.Task.Store(task)
		tasks.add(t)
	}

	jobs := make(map[int64]ImportJob)
	for _, job := range restoredJobs {
		jobVersion, err := normalizeImportVersion(job.GetVersion())
		if err != nil {
			return nil, err
		}
		job.Version = jobVersion
		normalizeImportJobAutoCommit(ctx, job)
		jobs[job.GetJobID()] = NewJob(job)
	}

	importMeta.Jobs = jobs
	importMeta.tasks = tasks
	importMeta.Catalog = catalog
	importMeta.jobIndex = make(map[jobIndexKey]typeutil.UniqueSet)
	importMeta.jobMu = lock.NewKeyLock[int64]()
	importMeta.taskMu = lock.NewKeyLock[int64]()
	// Restore sizing before publishing tasks to the scheduler. All jobs share
	// one probe deadline so startup does not wait a full interval per job.
	sizingCtx, cancel := context.WithTimeout(ctx, Params.DataCoordCfg.ImportCheckIntervalHigh.GetAsDuration(time.Second))
	defer cancel()
	for _, job := range jobs {
		importMeta.indexJob(nil, job)
		if job.GetState() != internalpb.ImportJobState_Completed && job.GetState() != internalpb.ImportJobState_Failed {
			restoreImportTaskSizes(sizingCtx, mt, job, tasks.listTasksByJob(job.GetJobID()))
		}
	}
	return importMeta, nil
}

func (m *Meta) AddJob(ctx context.Context, job ImportJob) error {
	jobVersion, err := normalizeImportVersion(job.GetVersion())
	if err != nil {
		return err
	}
	jobID := job.GetJobID()
	return m.withJobLock(jobID, func() (ImportEvent, error) {
		m.Mu.RLock()
		originJob := m.Jobs[jobID]
		m.Mu.RUnlock()

		job.(*Job).Version = jobVersion
		jobToSave := job
		if originJob != nil {
			merged := originJob.Clone()
			merged.(*Job).ReadyVchannels = lo.Union(originJob.GetReadyVchannels(), job.GetReadyVchannels())
			jobToSave = merged
		} else if j := jobToSave.(*Job); j.createdAt.IsZero() {
			now := time.Now()
			j.createdAt = now
			j.updatedAt = now
		}
		if err := m.Catalog.Update(ctx, metastore.SaveImportJob(jobToSave.(*Job).ImportJob)); err != nil {
			return nil, err
		}
		m.Mu.Lock()
		m.Jobs[jobID] = jobToSave
		m.indexJob(originJob, jobToSave)
		m.Mu.Unlock()
		return JobChangeEvent{Before: originJob, After: jobToSave}, nil
	})
}

func (m *Meta) UpdateJob(ctx context.Context, jobID int64, actions ...UpdateJobAction) error {
	return m.withJobLock(jobID, func() (ImportEvent, error) {
		m.Mu.RLock()
		job, ok := m.Jobs[jobID]
		m.Mu.RUnlock()
		if !ok {
			return nil, nil
		}
		beforeState := job.GetState()
		if beforeState == internalpb.ImportJobState_Completed ||
			beforeState == internalpb.ImportJobState_Failed {
			// import job is already completed or failed, no need to update
			return nil, nil
		}

		updatedJob := job.Clone()
		for _, action := range actions {
			action(updatedJob)
		}
		if err := m.Catalog.Update(ctx, metastore.SaveImportJob(updatedJob.(*Job).ImportJob)); err != nil {
			return nil, err
		}
		if updatedJob.GetState() != beforeState {
			updatedJob.(*Job).updatedAt = time.Now()
		}
		m.Mu.Lock()
		m.Jobs[jobID] = updatedJob
		m.indexJob(job, updatedJob)
		m.Mu.Unlock()
		return JobChangeEvent{Before: job, After: updatedJob}, nil
	})
}

func (m *Meta) GetJob(ctx context.Context, jobID int64) ImportJob {
	m.Mu.RLock()
	defer m.Mu.RUnlock()
	return m.Jobs[jobID]
}

func (m *Meta) GetJobBy(ctx context.Context, filters ...ImportJobFilter) []ImportJob {
	q := buildJobQuery(filters)
	m.Mu.RLock()
	defer m.Mu.RUnlock()
	ret := make([]ImportJob, 0)
	for key, ids := range m.jobIndex {
		if !q.matchKey(key.version, key.state) {
			continue
		}
		for jobID := range ids {
			if job, ok := m.Jobs[jobID]; ok && q.matchPredicates(job) {
				ret = append(ret, job)
			}
		}
	}
	return ret
}

func (m *Meta) CountJobBy(ctx context.Context, filters ...ImportJobFilter) int {
	q := buildJobQuery(filters)
	m.Mu.RLock()
	defer m.Mu.RUnlock()
	count := 0
	for key, ids := range m.jobIndex {
		if !q.matchKey(key.version, key.state) {
			continue
		}
		if len(q.predicates) == 0 {
			count += len(ids)
			continue
		}
		for jobID := range ids {
			if job, ok := m.Jobs[jobID]; ok && q.matchPredicates(job) {
				count++
			}
		}
	}
	return count
}

func (m *Meta) RemoveJob(ctx context.Context, jobID int64) error {
	m.jobMu.Lock(jobID)
	defer m.jobMu.Unlock(jobID)

	m.Mu.RLock()
	job, ok := m.Jobs[jobID]
	m.Mu.RUnlock()
	if !ok {
		return nil
	}
	if err := m.Catalog.Update(ctx, metastore.DropImportJob(jobID)); err != nil {
		return err
	}
	m.Mu.Lock()
	delete(m.Jobs, jobID)
	m.indexJob(job, nil)
	m.Mu.Unlock()
	return nil
}

func (m *Meta) saveTask(ctx context.Context, task ImportTask) error {
	switch task.GetType() {
	case PreImportTaskType:
		return m.Catalog.Update(ctx, metastore.SavePreImportTask(task.(*PreImportTask).Task.Load()))
	case ImportTaskType:
		return m.Catalog.Update(ctx, metastore.SaveImportTask(task.(*Task).Task.Load()))
	case ReshardTaskType:
		return m.Catalog.Update(ctx, metastore.SaveReshardTask(task.(*reshardTask).task.Load()))
	case ImportTaskV3Type:
		return m.Catalog.Update(ctx, metastore.SaveImportTaskV3(task.(*importTaskV3).task.Load()))
	case PreImportTaskV3Type:
		return m.Catalog.Update(ctx, metastore.SavePreImportTaskV3(task.(*preImportV3Task).task.Load()))
	default:
		return merr.WrapErrServiceInternalMsg("unsupported import task type: %s", task.GetType())
	}
}

func (m *Meta) dropTask(ctx context.Context, task ImportTask) error {
	taskID := task.GetTaskID()
	switch task.GetType() {
	case PreImportTaskType:
		return m.Catalog.Update(ctx, metastore.DropPreImportTask(taskID))
	case ImportTaskType:
		return m.Catalog.Update(ctx, metastore.DropImportTask(taskID))
	case ReshardTaskType:
		return m.Catalog.Update(ctx, metastore.DropReshardTask(taskID))
	case ImportTaskV3Type:
		return m.Catalog.Update(ctx, metastore.DropImportTaskV3(taskID))
	case PreImportTaskV3Type:
		return m.Catalog.Update(ctx, metastore.DropPreImportTaskV3(taskID))
	default:
		return merr.WrapErrServiceInternalMsg("unsupported import task type: %s", task.GetType())
	}
}

func storeTask(dst, src ImportTask) {
	switch src.GetType() {
	case PreImportTaskType:
		dst.(*PreImportTask).Task.Store(src.(*PreImportTask).Task.Load())
	case ImportTaskType:
		dst.(*Task).Task.Store(src.(*Task).Task.Load())
	case ReshardTaskType:
		dst.(*reshardTask).task.Store(src.(*reshardTask).task.Load())
	case ImportTaskV3Type:
		dst.(*importTaskV3).task.Store(src.(*importTaskV3).task.Load())
	case PreImportTaskV3Type:
		dst.(*preImportV3Task).task.Store(src.(*preImportV3Task).task.Load())
	}
}

func (m *Meta) AddTask(ctx context.Context, task ImportTask) error {
	taskID := task.GetTaskID()
	jobID := task.GetJobID()
	return m.withTaskLock(taskID, func() (ImportEvent, error) {
		if err := m.saveTask(ctx, task); err != nil {
			return nil, err
		}
		snapshot := task.Clone()
		m.Mu.Lock()
		m.tasks.add(task)
		job := m.Jobs[jobID]
		m.Mu.Unlock()
		return TaskChangeEvent{Task: snapshot, Job: job}, nil
	})
}

func (m *Meta) UpdateTask(ctx context.Context, taskID int64, actions ...UpdateAction) error {
	return m.withTaskLock(taskID, func() (ImportEvent, error) {
		m.Mu.RLock()
		task := m.tasks.get(taskID)
		m.Mu.RUnlock()
		if task == nil {
			return nil, nil
		}
		jobID := task.GetJobID()
		prevState := task.GetState()
		updatedTask := task.Clone()
		for _, action := range actions {
			action(updatedTask)
		}
		if err := m.saveTask(ctx, updatedTask); err != nil {
			return nil, err
		}
		m.Mu.Lock()
		storeTask(task, updatedTask)
		job := m.Jobs[jobID]
		m.Mu.Unlock()
		return TaskChangeEvent{PrevState: prevState, Task: updatedTask, Job: job}, nil
	})
}

func (m *Meta) GetTask(ctx context.Context, taskID int64) ImportTask {
	m.Mu.RLock()
	defer m.Mu.RUnlock()
	return m.tasks.get(taskID)
}

func (m *Meta) GetTaskBy(ctx context.Context, filters ...ImportTaskFilter) []ImportTask {
	m.Mu.RLock()
	defer m.Mu.RUnlock()
	ret := make([]ImportTask, 0)
	for _, task := range m.tasks.tasks {
		if matchTask(task, filters) {
			ret = append(ret, task)
		}
	}
	return ret
}

func (m *Meta) GetTaskByJob(ctx context.Context, jobID int64, filters ...ImportTaskFilter) []ImportTask {
	m.Mu.RLock()
	defer m.Mu.RUnlock()
	return filterTasks(m.tasks.listTasksByJob(jobID), filters...)
}

func matchTask(task ImportTask, filters []ImportTaskFilter) bool {
	for _, f := range filters {
		if !f(task) {
			return false
		}
	}
	return true
}

func filterTasks(tasks []ImportTask, filters ...ImportTaskFilter) []ImportTask {
	ret := make([]ImportTask, 0)
	for _, task := range tasks {
		if matchTask(task, filters) {
			ret = append(ret, task)
		}
	}
	return ret
}

func (m *Meta) RemoveTask(ctx context.Context, taskID int64) error {
	m.taskMu.Lock(taskID)
	defer m.taskMu.Unlock(taskID)

	m.Mu.RLock()
	task := m.tasks.get(taskID)
	m.Mu.RUnlock()
	if task == nil {
		return nil
	}
	if err := m.dropTask(ctx, task); err != nil {
		return err
	}
	m.Mu.Lock()
	m.tasks.remove(taskID)
	m.Mu.Unlock()
	return nil
}

func (m *Meta) TaskStatsJSON(ctx context.Context) string {
	tasks := m.tasks.listTaskStats()

	ret, err := json.Marshal(tasks)
	if err != nil {
		return ""
	}
	return string(ret)
}

func (m *Meta) HandleCommitVchannel(ctx context.Context, jobID int64, vchannel string, callback func() error) error {
	return m.withJobLock(jobID, func() (ImportEvent, error) {
		m.Mu.RLock()
		job := m.Jobs[jobID]
		m.Mu.RUnlock()
		if job == nil {
			return nil, merr.WrapErrImportSysFailedMsg("job %d not found", jobID)
		}
		beforeJob := job
		switch job.GetState() {
		case internalpb.ImportJobState_Uncommitted, internalpb.ImportJobState_Committing:
			// continue
		case internalpb.ImportJobState_Completed, internalpb.ImportJobState_Failed:
			return nil, nil
		default:
			// Do not record committed_vchannels while the import task is still
			// importing. The caller must retry after the job becomes Uncommitted;
			// otherwise a later retry would treat this vchannel as committed even
			// though the visibility callback has not run.
			return nil, merr.WrapErrImportSysFailedMsg("job %d is in state %s, waiting for Uncommitted", jobID, job.GetState())
		}
		// Idempotency: if vchannel already committed, skip.
		if slices.Contains(job.GetCommittedVchannels(), vchannel) {
			return nil, nil
		}
		var evt ImportEvent
		if job.GetState() == internalpb.ImportJobState_Uncommitted {
			updatedJob := job.Clone()
			updatedJob.(*Job).State = internalpb.ImportJobState_Committing
			if err := m.Catalog.Update(ctx, metastore.SaveImportJob(updatedJob.(*Job).ImportJob)); err != nil {
				return nil, err
			}
			updatedJob.(*Job).updatedAt = time.Now()
			m.Mu.Lock()
			m.Jobs[jobID] = updatedJob
			m.indexJob(job, updatedJob)
			m.Mu.Unlock()
			job = updatedJob
			evt = JobChangeEvent{Before: beforeJob, After: updatedJob}
		}
		// Move the job into commit phase before making any segment visible, then
		// execute the callback before persisting the committed vchannel.
		// If callback fails, we return error without persisting committed_vchannels;
		// the caller retries and the callback will be invoked again. This avoids the
		// scenario where committed_vchannels is persisted but callback fails, causing
		// the idempotency check to skip the callback on retry (data stays invisible
		// forever).
		// The callback (setting is_importing=false) is idempotent, so re-execution on
		// retry after a persist failure is safe.
		//
		// Visibility ordering note: the callback clears segment meta (is_importing=false)
		// before this function persists job meta (committed_vchannels). Therefore a
		// vchannel's imported data can become visible before the job-level transition
		// to Completed (which happens later in checkCommittingJob once all vchannels
		// have been recorded here). This is inherent to per-vchannel commit fences —
		// 2PC for import is per-vchannel-atomic, not job-atomic.
		if err := callback(); err != nil {
			return evt, err
		}
		updatedJob := job.Clone()
		updatedJob.(*Job).CommittedVchannels = append(updatedJob.GetCommittedVchannels(), vchannel)
		if err := m.Catalog.Update(ctx, metastore.SaveImportJob(updatedJob.(*Job).ImportJob)); err != nil {
			return evt, err
		}
		m.Mu.Lock()
		m.Jobs[jobID] = updatedJob
		m.Mu.Unlock()
		return JobChangeEvent{Before: beforeJob, After: updatedJob}, nil
	})
}
