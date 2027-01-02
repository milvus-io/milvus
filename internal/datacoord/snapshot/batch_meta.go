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

package snapshot

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/lock"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const DropCollectionOperation = "DropCollection"

const (
	batchPending   = datapb.BatchSnapshotJobState_BatchSnapshotJobPending
	batchExecuting = datapb.BatchSnapshotJobState_BatchSnapshotJobExecuting
	batchCompleted = datapb.BatchSnapshotJobState_BatchSnapshotJobCompleted
	batchFailed    = datapb.BatchSnapshotJobState_BatchSnapshotJobFailed

	// Reserved job ID stores the last recycled replicated admission.
	batchSnapshotWatermarkJobID int64 = 0
)

type activeBatchJob struct {
	jobID              int64
	snapshotName       string
	cursorCollectionID int64
	cchannelFreezeTs   uint64
	replicated         bool
	excludedRestoreIDs []int64
}

func (job activeBatchJob) covers(id int64, createdAt uint64) bool {
	if id < job.cursorCollectionID {
		return false
	}
	if !job.replicated {
		return createdAt < job.cchannelFreezeTs
	}
	// A target published on the primary can still be restoring here.
	// The immutable primary decision wins over local completion time.
	_, excluded := slices.BinarySearch(job.excludedRestoreIDs, id)
	return !excluded
}

// BatchSnapshotMeta publishes immutable records only after the catalog write succeeds.
// Active job barriers are published via an atomic snapshot so hot GC and compaction
// gates never contend with catalog I/O or nest BatchSnapshotMeta.mu under SegmentProtectionMu.
type BatchSnapshotMeta struct {
	mu              sync.RWMutex
	jobLocks        *lock.KeyLock[int64]
	catalog         metastore.GenericCatalog
	jobs            map[int64]*datapb.BatchSnapshotJob
	active          map[string]*datapb.BatchSnapshotJob
	invalid         map[int64]map[int64]string
	activeSnap      atomic.Pointer[[]activeBatchJob]
	recycledThrough atomic.Uint64
}

func NewBatchSnapshotMeta(ctx context.Context, catalog metastore.GenericCatalog) (*BatchSnapshotMeta, error) {
	jobs, err := metastore.ListValues[*datapb.BatchSnapshotJob](ctx, catalog, metastore.BatchSnapshotJobType, nil)
	if err != nil {
		return nil, err
	}
	m := &BatchSnapshotMeta{
		jobLocks: lock.NewKeyLock[int64](),
		invalid:  make(map[int64]map[int64]string),
		catalog:  catalog,
		jobs:     make(map[int64]*datapb.BatchSnapshotJob),
		active:   make(map[string]*datapb.BatchSnapshotJob),
	}
	for _, job := range jobs {
		if job.JobId == batchSnapshotWatermarkJobID {
			if job.Replicated {
				m.recycledThrough.Store(job.CchannelFreezeTs)
			}
			continue
		}
		m.publishLocked(job)
		if job.State == batchPending || job.State == batchExecuting {
			bad, err := metastore.ListBatchSnapshotInvalidations(ctx, catalog, job.JobId)
			if err != nil {
				return nil, err
			}
			m.invalid[job.JobId] = bad
		}
	}
	m.storeActiveSnapshotLocked()
	return m, nil
}

func (m *BatchSnapshotMeta) publishLocked(job *datapb.BatchSnapshotJob) {
	m.jobs[job.JobId] = job
	if job.State == batchPending || job.State == batchExecuting {
		m.active[job.SnapshotName] = job
	} else {
		if old := m.active[job.SnapshotName]; old != nil && old.JobId == job.JobId {
			delete(m.active, job.SnapshotName)
		}
		delete(m.invalid, job.JobId)
	}
	m.storeActiveSnapshotLocked()
}

func (m *BatchSnapshotMeta) storeActiveSnapshotLocked() {
	snap := make([]activeBatchJob, 0, len(m.active))
	for _, job := range m.active {
		snap = append(snap, activeBatchJob{
			jobID:              job.JobId,
			snapshotName:       job.SnapshotName,
			cursorCollectionID: job.CursorCollectionId,
			cchannelFreezeTs:   job.CchannelFreezeTs,
			replicated:         job.Replicated,
			excludedRestoreIDs: job.ExcludedRestoreIds,
		})
	}
	m.activeSnap.Store(&snap)
}

func (m *BatchSnapshotMeta) ActiveCount() int64 {
	snap := m.activeSnap.Load()
	if snap == nil {
		return 0
	}
	return int64(len(*snap))
}

func (m *BatchSnapshotMeta) NameReserved(name string) bool {
	snap := m.activeSnap.Load()
	if snap == nil {
		return false
	}
	for _, job := range *snap {
		if job.snapshotName == name {
			return true
		}
	}
	return false
}

func (m *BatchSnapshotMeta) IsCollectionProtected(id int64, createdAt uint64) bool {
	snap := m.activeSnap.Load()
	if snap == nil || len(*snap) == 0 {
		return false
	}
	for _, job := range *snap {
		// Pre-broadcast reservations (cchannelFreezeTs == 0) protect all collections
		// until CreateAllSnapshotsV2AckCallback records the final WAL fences.
		if id < 0 || job.cchannelFreezeTs == 0 || job.covers(id, createdAt) {
			return true
		}
	}
	return false
}

// InvalidateCollection records destructive DDL before it can retire fenced segments.
// Each affected collection gets its own key; the checkpoint stays bounded.
func (m *BatchSnapshotMeta) InvalidateCollection(ctx context.Context, id int64, createdAt uint64, operation string) error {
	snap := m.activeSnap.Load()
	if snap == nil || len(*snap) == 0 {
		return nil
	}
	for _, job := range *snap {
		if job.cchannelFreezeTs == 0 || !job.covers(id, createdAt) {
			continue
		}
		if err := m.invalidateForJob(ctx, job, id, operation); err != nil {
			return err
		}
	}
	return nil
}

func (m *BatchSnapshotMeta) invalidateForJob(ctx context.Context, job activeBatchJob, id int64, operation string) error {
	m.jobLocks.Lock(job.jobID)
	defer m.jobLocks.Unlock(job.jobID)

	m.mu.RLock()
	active := m.active[job.snapshotName]
	stillActive := active != nil && active.JobId == job.jobID
	existing := m.invalid[job.jobID][id]
	m.mu.RUnlock()
	if !stillActive {
		return nil
	}
	if existing != "" && (operation != DropCollectionOperation || existing == operation) {
		return nil
	}
	if err := m.catalog.Update(ctx, metastore.SaveBatchSnapshotInvalidation(job.jobID, id, operation)); err != nil {
		return err
	}
	m.mu.Lock()
	if cur := m.active[job.snapshotName]; cur != nil && cur.JobId == job.jobID {
		if m.invalid[job.jobID] == nil {
			m.invalid[job.jobID] = make(map[int64]string)
		}
		if m.invalid[job.jobID][id] != DropCollectionOperation {
			m.invalid[job.jobID][id] = operation
		}
	}
	m.mu.Unlock()
	return nil
}

func (m *BatchSnapshotMeta) checkCollection(name string, id int64) error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if job := m.active[name]; job != nil {
		if operation, ok := m.invalid[job.JobId][id]; ok {
			if operation == DropCollectionOperation {
				return merr.WrapErrCollectionNotFound(id)
			}
			return merr.WrapErrDataIntegrityMsg("historical data for collection %d invalidated after batch snapshot fence by %s", id, operation)
		}
	}
	return nil
}

// IsPreBroadcastBatchJob reports whether job is a durable pre-broadcast barrier
// waiting for CreateAllSnapshotsV2AckCallback to record its WAL fences.
func IsPreBroadcastBatchJob(job *datapb.BatchSnapshotJob) bool {
	return job != nil && job.State == batchPending && job.CchannelFreezeTs == 0 && len(job.PchannelFences) == 0
}

func (m *BatchSnapshotMeta) GetJob(id int64) *datapb.BatchSnapshotJob {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if job := m.jobs[id]; job != nil {
		return proto.Clone(job).(*datapb.BatchSnapshotJob)
	}
	return nil
}

// GetActiveJobByName returns the active (Pending or Executing) job reserving
// name, if any.
func (m *BatchSnapshotMeta) GetActiveJobByName(name string) *datapb.BatchSnapshotJob {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if active := m.active[name]; active != nil {
		return proto.Clone(active).(*datapb.BatchSnapshotJob)
	}
	return nil
}

func (m *BatchSnapshotMeta) save(ctx context.Context, job *datapb.BatchSnapshotJob, create bool) error {
	if create {
		m.mu.RLock()
		exists := m.jobs[job.JobId] != nil
		active := m.active[job.SnapshotName]
		m.mu.RUnlock()
		if exists || (job.Replicated && job.CchannelFreezeTs <= m.recycledThrough.Load()) {
			return nil
		}
		// A standalone job can still be draining when this cluster joins
		// a topology. Preserve its barrier until its final checkpoint.
		if job.Replicated && active != nil {
			return merr.WrapErrServiceNotReadyMsg("snapshot name %s is still reserved by batch job %d", job.SnapshotName, active.JobId)
		}
	}
	if err := m.catalog.Update(ctx, metastore.SaveBatchSnapshotJob(job)); err != nil {
		return err
	}
	cloned := proto.Clone(job).(*datapb.BatchSnapshotJob)
	m.mu.Lock()
	if !create || m.jobs[job.JobId] == nil {
		m.publishLocked(cloned)
	}
	m.mu.Unlock()
	return nil
}

func (m *BatchSnapshotMeta) drop(ctx context.Context, id int64) error {
	m.jobLocks.Lock(id)
	defer m.jobLocks.Unlock(id)
	if job := m.GetJob(id); job.GetReplicated() {
		// Admissions are ordered by the exclusive cluster key. Serialize
		// recycling across jobs and persist the watermark before deletion
		// so neither a crash nor a delayed WAL replay can resurrect a job.
		m.jobLocks.Lock(batchSnapshotWatermarkJobID)
		defer m.jobLocks.Unlock(batchSnapshotWatermarkJobID)
		if job.CchannelFreezeTs > m.recycledThrough.Load() {
			mark := &datapb.BatchSnapshotJob{JobId: batchSnapshotWatermarkJobID, Replicated: true, CchannelFreezeTs: job.CchannelFreezeTs}
			if err := m.catalog.Update(ctx, metastore.SaveBatchSnapshotJob(mark)); err != nil {
				return err
			}
			m.recycledThrough.Store(job.CchannelFreezeTs)
		}
	}
	// Keep the job until its invalidation prefix is removed; a restart can retry cleanup.
	if err := m.catalog.Update(ctx, metastore.DropBatchSnapshotInvalidations(id)); err != nil {
		return err
	}
	if err := m.catalog.Update(ctx, metastore.DropBatchSnapshotJob(id)); err != nil {
		return err
	}
	m.mu.Lock()
	if old := m.jobs[id]; old != nil {
		if active := m.active[old.SnapshotName]; active != nil && active.JobId == id {
			delete(m.active, old.SnapshotName)
			m.storeActiveSnapshotLocked()
		}
	}
	delete(m.invalid, id)
	delete(m.jobs, id)
	m.mu.Unlock()
	return nil
}
