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

package uniquejob

import (
	"cmp"
	"context"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// MetaKV is the minimal etcd/MetaKV surface required by the uniquejob catalog.
// kv.MetaKv satisfies this interface directly.
type MetaKV interface {
	Save(ctx context.Context, key, value string) error
	MultiSave(ctx context.Context, kvs map[string]string) error
	MultiRemove(ctx context.Context, keys []string) error
	LoadWithPrefix(ctx context.Context, key string) ([]string, []string, error)
	GetPath(key string) string
	MaxTxnOps() int
}

var (
	_ MetaKV                = (kv.MetaKv)(nil)
	_ Meta                  = (*metaStore)(nil)
	_ meta.PKUniqueJobFence = (*metaStore)(nil)
)

var deterministicMarshal = proto.MarshalOptions{Deterministic: true}

// Meta is the durable etcd-backed catalog for PKUniqueJob and PKTask metadata.
// All returned protos are deep clones so callers never race with concurrent writes.
type Meta interface {
	Reload(ctx context.Context) error
	CreateJob(ctx context.Context, job *pkindexpb.PKUniqueJobMeta) error
	SaveJob(ctx context.Context, job *pkindexpb.PKUniqueJobMeta) error
	GetJob(jobID int64) *pkindexpb.PKUniqueJobMeta
	ListJobs() []*pkindexpb.PKUniqueJobMeta
	SaveTasks(ctx context.Context, tasks ...*pkindexpb.PKTaskMeta) error
	GetTask(jobID int64, logicalID string) *pkindexpb.PKTaskMeta
	ListTasks(jobID int64, vchannel string) []*pkindexpb.PKTaskMeta
	DeleteJobAndTasks(ctx context.Context, jobID int64) error
	HasActiveJob(collectionID int64) (jobID int64, ok bool)
	IsCompactionBlocked(collectionID int64) bool
	IsCollectionCompactionBlocked(collectionID int64) bool
	IsCollectionTTLCompactionPaused(collectionID int64) bool
	JobAlive(ctx context.Context, jobID int64) (bool, error)
	LatestFailedBackfill(collectionID int64, indexName string) *pkindexpb.PKUniqueJobMeta
	ClearFailedBackfill(ctx context.Context, collectionID int64, indexName string) error
}

type metaStore struct {
	kv              MetaKV
	failedRetainTTL func() time.Duration
	now             func() time.Time

	// writeMu serializes etcd mutations so concurrent saves/deletes never
	// reorder memory state against persisted KV state. mu is only held for
	// fast in-memory map reads/writes (never across I/O).
	writeMu sync.Mutex

	mu    sync.RWMutex
	jobs  map[int64]*pkindexpb.PKUniqueJobMeta
	tasks map[int64]map[string]*pkindexpb.PKTaskMeta
}

// NewMeta constructs an etcd-backed PKUniqueJob Meta catalog.
func NewMeta(metaKV MetaKV, failedRetainTTL func() time.Duration) Meta {
	if failedRetainTTL == nil {
		failedRetainTTL = func() time.Duration {
			return ConfigFromParams().FailedJobRetainTTL
		}
	}
	return &metaStore{
		kv:              metaKV,
		failedRetainTTL: failedRetainTTL,
		now:             time.Now,
		jobs:            make(map[int64]*pkindexpb.PKUniqueJobMeta),
		tasks:           make(map[int64]map[string]*pkindexpb.PKTaskMeta),
	}
}

func (m *metaStore) Reload(ctx context.Context) error {
	m.writeMu.Lock()
	defer m.writeMu.Unlock()

	jobKeys, jobVals, err := m.kv.LoadWithPrefix(ctx, JobMetaPrefix)
	if err != nil {
		return merr.Wrap(err, "load pk unique jobs from meta kv")
	}
	if len(jobKeys) != len(jobVals) {
		return merr.WrapErrServiceInternalMsg("pk unique job kv returned %d keys and %d values", len(jobKeys), len(jobVals))
	}

	taskKeys, taskVals, err := m.kv.LoadWithPrefix(ctx, TaskMetaPrefix)
	if err != nil {
		return merr.Wrap(err, "load pk unique tasks from meta kv")
	}
	if len(taskKeys) != len(taskVals) {
		return merr.WrapErrServiceInternalMsg("pk unique task kv returned %d keys and %d values", len(taskKeys), len(taskVals))
	}

	jobs := make(map[int64]*pkindexpb.PKUniqueJobMeta, len(jobVals))
	for i, val := range jobVals {
		var job pkindexpb.PKUniqueJobMeta
		if err := proto.Unmarshal([]byte(val), &job); err != nil {
			return merr.WrapErrDataIntegrity(err, "unmarshal pk unique job %s", stripRootPrefix(m.kv, JobMetaPrefix, jobKeys[i]))
		}
		if job.GetJobId() <= 0 {
			return merr.WrapErrDataIntegrityMsg("pk unique job %s has invalid job_id %d", stripRootPrefix(m.kv, JobMetaPrefix, jobKeys[i]), job.GetJobId())
		}
		jobs[job.GetJobId()] = &job
	}

	tasks := make(map[int64]map[string]*pkindexpb.PKTaskMeta)
	for i, val := range taskVals {
		var t pkindexpb.PKTaskMeta
		if err := proto.Unmarshal([]byte(val), &t); err != nil {
			return merr.WrapErrDataIntegrity(err, "unmarshal pk unique task %s", stripRootPrefix(m.kv, TaskMetaPrefix, taskKeys[i]))
		}
		if t.GetJobId() <= 0 || t.GetLogicalId() == "" {
			return merr.WrapErrDataIntegrityMsg("pk unique task %s has invalid job_id %d or empty logical_id", stripRootPrefix(m.kv, TaskMetaPrefix, taskKeys[i]), t.GetJobId())
		}
		byLogical := tasks[t.GetJobId()]
		if byLogical == nil {
			byLogical = make(map[string]*pkindexpb.PKTaskMeta)
			tasks[t.GetJobId()] = byLogical
		}
		byLogical[t.GetLogicalId()] = &t
	}

	m.mu.Lock()
	m.jobs = jobs
	m.tasks = tasks
	m.updateMetricsLocked()
	m.mu.Unlock()

	mlog.Info(ctx, "reloaded pk unique job meta",
		mlog.Int("jobs", len(jobs)),
		mlog.Int("tasks", len(taskVals)))
	return nil
}

func stripRootPrefix(metaKV MetaKV, prefix, fullKey string) string {
	root := strings.TrimSuffix(metaKV.GetPath(prefix), prefix)
	return strings.TrimPrefix(fullKey, root)
}

func (m *metaStore) CreateJob(ctx context.Context, job *pkindexpb.PKUniqueJobMeta) error {
	if job == nil || job.GetJobId() <= 0 || job.GetCollectionId() <= 0 {
		return merr.WrapErrServiceInternalMsg("pk unique job requires positive job_id and collection_id")
	}
	m.writeMu.Lock()
	defer m.writeMu.Unlock()

	m.mu.RLock()
	_, exists := m.jobs[job.GetJobId()]
	m.mu.RUnlock()
	if exists {
		return nil
	}

	clone := proto.CloneOf(job)
	nowMs := m.now().UnixMilli()
	if clone.CreateTs == 0 {
		clone.CreateTs = nowMs
	}
	clone.UpdateTs = nowMs

	data, err := deterministicMarshal.Marshal(clone)
	if err != nil {
		return merr.WrapErrServiceInternalErr(err, "marshal pk unique job %d", clone.GetJobId())
	}
	key := JobMetaKey(clone.GetCollectionId(), clone.GetJobId())
	if err := m.kv.Save(ctx, key, string(data)); err != nil {
		return merr.Wrapf(err, "save pk unique job %d", clone.GetJobId())
	}

	m.mu.Lock()
	m.jobs[clone.GetJobId()] = clone
	m.updateMetricsLocked()
	m.mu.Unlock()
	return nil
}

func (m *metaStore) SaveJob(ctx context.Context, job *pkindexpb.PKUniqueJobMeta) error {
	if job == nil || job.GetJobId() <= 0 || job.GetCollectionId() <= 0 {
		return merr.WrapErrServiceInternalMsg("pk unique job requires positive job_id and collection_id")
	}
	m.writeMu.Lock()
	defer m.writeMu.Unlock()

	clone := proto.CloneOf(job)
	nowMs := m.now().UnixMilli()
	if clone.CreateTs == 0 {
		clone.CreateTs = nowMs
	}
	clone.UpdateTs = nowMs

	data, err := deterministicMarshal.Marshal(clone)
	if err != nil {
		return merr.WrapErrServiceInternalErr(err, "marshal pk unique job %d", clone.GetJobId())
	}
	key := JobMetaKey(clone.GetCollectionId(), clone.GetJobId())
	if err := m.kv.Save(ctx, key, string(data)); err != nil {
		return merr.Wrapf(err, "save pk unique job %d", clone.GetJobId())
	}

	m.mu.Lock()
	m.jobs[clone.GetJobId()] = clone
	m.updateMetricsLocked()
	m.mu.Unlock()
	return nil
}

func (m *metaStore) GetJob(jobID int64) *pkindexpb.PKUniqueJobMeta {
	m.mu.RLock()
	defer m.mu.RUnlock()
	job := m.jobs[jobID]
	if job == nil {
		return nil
	}
	return proto.CloneOf(job)
}

func (m *metaStore) ListJobs() []*pkindexpb.PKUniqueJobMeta {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]*pkindexpb.PKUniqueJobMeta, 0, len(m.jobs))
	for _, job := range m.jobs {
		out = append(out, proto.CloneOf(job))
	}
	slices.SortFunc(out, func(a, b *pkindexpb.PKUniqueJobMeta) int {
		return cmp.Compare(a.GetJobId(), b.GetJobId())
	})
	return out
}

func (m *metaStore) SaveTasks(ctx context.Context, tasks ...*pkindexpb.PKTaskMeta) error {
	if len(tasks) == 0 {
		return nil
	}
	m.writeMu.Lock()
	defer m.writeMu.Unlock()

	clones := make([]*pkindexpb.PKTaskMeta, 0, len(tasks))
	entries := make([]kvEntry, 0, len(tasks))
	for _, t := range tasks {
		if t == nil || t.GetJobId() <= 0 || t.GetLogicalId() == "" {
			return merr.WrapErrServiceInternalMsg("pk unique task requires positive job_id and non-empty logical_id")
		}
		clone := proto.CloneOf(t)
		data, err := deterministicMarshal.Marshal(clone)
		if err != nil {
			return merr.WrapErrServiceInternalErr(err, "marshal pk unique task %d/%s", clone.GetJobId(), clone.GetLogicalId())
		}
		clones = append(clones, clone)
		entries = append(entries, kvEntry{
			key: TaskMetaKey(clone.GetJobId(), clone.GetLogicalId()),
			val: string(data),
		})
	}

	limit := m.txnLimit()
	for batch := range slices.Chunk(entries, limit) {
		kvs := make(map[string]string, len(batch))
		for _, e := range batch {
			kvs[e.key] = e.val
		}
		if err := m.kv.MultiSave(ctx, kvs); err != nil {
			return merr.Wrap(err, "save pk unique tasks")
		}
	}

	m.mu.Lock()
	for _, clone := range clones {
		byLogical := m.tasks[clone.GetJobId()]
		if byLogical == nil {
			byLogical = make(map[string]*pkindexpb.PKTaskMeta)
			m.tasks[clone.GetJobId()] = byLogical
		}
		byLogical[clone.GetLogicalId()] = clone
	}
	m.mu.Unlock()
	return nil
}

type kvEntry struct {
	key string
	val string
}

func (m *metaStore) txnLimit() int {
	limit := m.kv.MaxTxnOps()
	if limit <= 0 {
		return 128
	}
	return limit
}

func (m *metaStore) GetTask(jobID int64, logicalID string) *pkindexpb.PKTaskMeta {
	m.mu.RLock()
	defer m.mu.RUnlock()
	t := m.tasks[jobID][logicalID]
	if t == nil {
		return nil
	}
	return proto.CloneOf(t)
}

func (m *metaStore) ListTasks(jobID int64, vchannel string) []*pkindexpb.PKTaskMeta {
	m.mu.RLock()
	defer m.mu.RUnlock()
	byLogical := m.tasks[jobID]
	if len(byLogical) == 0 {
		return nil
	}
	out := make([]*pkindexpb.PKTaskMeta, 0, len(byLogical))
	for _, t := range byLogical {
		if vchannel != "" && t.GetVchannel() != vchannel {
			continue
		}
		out = append(out, proto.CloneOf(t))
	}
	slices.SortFunc(out, func(a, b *pkindexpb.PKTaskMeta) int {
		return cmp.Compare(a.GetLogicalId(), b.GetLogicalId())
	})
	return out
}

func (m *metaStore) DeleteJobAndTasks(ctx context.Context, jobID int64) error {
	m.writeMu.Lock()
	defer m.writeMu.Unlock()
	return m.deleteJobAndTasksLocked(ctx, jobID)
}

func (m *metaStore) deleteJobAndTasksLocked(ctx context.Context, jobID int64) error {
	m.mu.RLock()
	job := m.jobs[jobID]
	byLogical := m.tasks[jobID]
	keys := make([]string, 0, len(byLogical)+1)
	if job != nil {
		keys = append(keys, JobMetaKey(job.GetCollectionId(), jobID))
	}
	for logicalID := range byLogical {
		keys = append(keys, TaskMetaKey(jobID, logicalID))
	}
	m.mu.RUnlock()

	if len(keys) == 0 {
		return nil
	}
	slices.Sort(keys)
	limit := m.txnLimit()
	for batch := range slices.Chunk(keys, limit) {
		if err := m.kv.MultiRemove(ctx, batch); err != nil {
			return merr.Wrapf(err, "delete pk unique job %d and its tasks", jobID)
		}
	}

	m.mu.Lock()
	delete(m.jobs, jobID)
	delete(m.tasks, jobID)
	m.updateMetricsLocked()
	m.mu.Unlock()
	return nil
}

func (m *metaStore) HasActiveJob(collectionID int64) (int64, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var activeID int64
	for _, job := range m.jobs {
		if job.GetCollectionId() == collectionID && !IsTerminalJobState(job.GetState()) {
			if activeID == 0 || job.GetJobId() < activeID {
				activeID = job.GetJobId()
			}
		}
	}
	return activeID, activeID > 0
}

func (m *metaStore) IsCompactionBlocked(collectionID int64) bool {
	_, active := m.HasActiveJob(collectionID)
	return active
}

func (m *metaStore) IsCollectionCompactionBlocked(collectionID int64) bool {
	return m.IsCompactionBlocked(collectionID)
}

func (m *metaStore) IsCollectionTTLCompactionPaused(collectionID int64) bool {
	return m.IsCompactionBlocked(collectionID)
}

func (m *metaStore) JobAlive(_ context.Context, jobID int64) (bool, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	job := m.jobs[jobID]
	return job != nil && !IsTerminalJobState(job.GetState()), nil
}

// LatestFailedBackfill returns the latest failed Backfill job for
// (collectionID, indexName) if no newer backfill job exists for that index
// name and the failure is within FailedJobRetainTTL.
func (m *metaStore) LatestFailedBackfill(collectionID int64, indexName string) *pkindexpb.PKUniqueJobMeta {
	if collectionID <= 0 || indexName == "" {
		return nil
	}
	m.mu.RLock()
	defer m.mu.RUnlock()

	var latest *pkindexpb.PKUniqueJobMeta
	for _, job := range m.jobs {
		if job.GetMode() != pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL ||
			job.GetCollectionId() != collectionID ||
			job.GetIndexName() != indexName {
			continue
		}
		if latest == nil ||
			job.GetCreateTs() > latest.GetCreateTs() ||
			(job.GetCreateTs() == latest.GetCreateTs() && job.GetJobId() > latest.GetJobId()) {
			latest = job
		}
	}
	if latest == nil || latest.GetState() != pkindexpb.PKJobState_PK_JOB_STATE_FAILED {
		return nil
	}
	// Explicit user DropIndex or DropCollection preemption is cancellation,
	// not an index build failure to surface in DescribeIndex.
	if latest.GetFailCode() == merr.Code(merr.ErrIndexNotFound) ||
		latest.GetFailCode() == merr.Code(merr.ErrCollectionNotFound) {
		return nil
	}
	if retainTTL := m.failedRetainTTL(); retainTTL > 0 {
		if m.now().UnixMilli()-latest.GetUpdateTs() > retainTTL.Milliseconds() {
			return nil
		}
	}
	return proto.CloneOf(latest)
}

// ClearFailedBackfill removes failed Backfill jobs matching collectionID (and
// indexName when non-empty).
func (m *metaStore) ClearFailedBackfill(ctx context.Context, collectionID int64, indexName string) error {
	m.writeMu.Lock()
	defer m.writeMu.Unlock()

	m.mu.RLock()
	var ids []int64
	for _, job := range m.jobs {
		if job.GetMode() != pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL ||
			job.GetCollectionId() != collectionID ||
			job.GetState() != pkindexpb.PKJobState_PK_JOB_STATE_FAILED {
			continue
		}
		if indexName != "" && job.GetIndexName() != indexName {
			continue
		}
		ids = append(ids, job.GetJobId())
	}
	m.mu.RUnlock()

	slices.Sort(ids)
	for _, id := range ids {
		if err := m.deleteJobAndTasksLocked(ctx, id); err != nil {
			return err
		}
	}
	return nil
}

func (m *metaStore) updateMetricsLocked() {
	type metricKey struct {
		mode  string
		state string
	}
	counts := make(map[metricKey]float64)
	for _, mode := range []pkindexpb.PKJobMode{
		pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL,
		pkindexpb.PKJobMode_PK_JOB_MODE_DEDUP,
	} {
		for _, state := range []pkindexpb.PKJobState{
			pkindexpb.PKJobState_PK_JOB_STATE_PENDING,
			pkindexpb.PKJobState_PK_JOB_STATE_PREPARING,
			pkindexpb.PKJobState_PK_JOB_STATE_SCANNING,
			pkindexpb.PKJobState_PK_JOB_STATE_PLANNING_SPLIT,
			pkindexpb.PKJobState_PK_JOB_STATE_MERGING,
			pkindexpb.PKJobState_PK_JOB_STATE_INSTALLING,
			pkindexpb.PKJobState_PK_JOB_STATE_PREWARMING,
			pkindexpb.PKJobState_PK_JOB_STATE_ACTIVATING,
			pkindexpb.PKJobState_PK_JOB_STATE_COMPLETED,
			pkindexpb.PKJobState_PK_JOB_STATE_FAILED,
		} {
			counts[metricKey{mode: mode.String(), state: state.String()}] = 0
		}
	}
	for _, job := range m.jobs {
		counts[metricKey{mode: job.GetMode().String(), state: job.GetState().String()}]++
	}
	for k, v := range counts {
		metrics.DataCoordPKUniqueJobState.WithLabelValues(k.mode, k.state).Set(v)
	}
}
