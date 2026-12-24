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
	"io"
	"net"
	"slices"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// PreBroadcastLeaseTimeout bounds how long an unacknowledged pre-broadcast
// reservation can hold the full-cluster barrier if DataCoord crashes between
// ReservePreBroadcastJob and WAL Broadcast. With BroadcastAckModeNone, normal
// handoff finishes in hundreds of milliseconds.
const (
	PreBroadcastLeaseTimeout       = 60 * time.Second
	batchFenceInitialGrace         = 2 * time.Second
	batchAmbiguousReconcileTimeout = 15 * time.Second
)

// PChannelCheckpointReader reads each PChannel's durable V2 WALCheckpoint from
// the StreamingNode catalog without RPCs to StreamingNodes.
type PChannelCheckpointReader interface {
	GetConsumeCheckpoint(ctx context.Context, pchannel string) (*streamingpb.WALCheckpoint, error)
}

type ambiguousSnapshotReconciler interface {
	ReconcileCommittedSnapshot(ctx context.Context, collectionID, snapshotID int64) (bool, error)
}

type committedSnapshotNameLister interface {
	ListCollectionIDsBySnapshotName(name string) []int64
}

type batchCollKey struct {
	jobID  int64
	collID int64
}

type BatchSnapshotManager struct {
	*BatchSnapshotMeta
	collections       *meta.Meta
	snapshots         SnapshotManager
	Checkpoints       PChannelCheckpointReader
	wake              chan struct{}
	ctx               context.Context
	cancel            context.CancelFunc
	startOnce         sync.Once
	wg                sync.WaitGroup
	pendingMu         sync.Mutex
	pendingIDs        map[batchCollKey]int64
	ambiguousIDs      map[batchCollKey]bool
	reconciledAdopted map[batchCollKey]bool
	pendingOutcomes   map[batchCollKey]batchCollResult
	pendingTerminal   map[int64]*datapb.BatchSnapshotJob
}

func NewBatchSnapshotManager(ctx context.Context, jobs *BatchSnapshotMeta, collections *meta.Meta, snapshots SnapshotManager) *BatchSnapshotManager {
	ctx, cancel := context.WithCancel(ctx)
	return &BatchSnapshotManager{
		BatchSnapshotMeta: jobs,
		collections:       collections,
		snapshots:         snapshots,
		wake:              make(chan struct{}, 1),
		ctx:               ctx,
		cancel:            cancel,
		pendingIDs:        make(map[batchCollKey]int64),
		ambiguousIDs:      make(map[batchCollKey]bool),
		reconciledAdopted: make(map[batchCollKey]bool),
		pendingOutcomes:   make(map[batchCollKey]batchCollResult),
		pendingTerminal:   make(map[int64]*datapb.BatchSnapshotJob),
	}
}

func (m *BatchSnapshotManager) getPendingID(jobID, collID int64) int64 {
	m.pendingMu.Lock()
	defer m.pendingMu.Unlock()
	return m.pendingIDs[batchCollKey{jobID: jobID, collID: collID}]
}

func (m *BatchSnapshotManager) setPendingID(jobID, collID, snapshotID int64) {
	if snapshotID <= 0 {
		return
	}
	m.pendingMu.Lock()
	defer m.pendingMu.Unlock()
	if m.pendingIDs == nil {
		m.pendingIDs = make(map[batchCollKey]int64)
	}
	m.pendingIDs[batchCollKey{jobID: jobID, collID: collID}] = snapshotID
}

func (m *BatchSnapshotManager) isPendingAmbiguous(jobID, collID int64) bool {
	m.pendingMu.Lock()
	defer m.pendingMu.Unlock()
	return m.ambiguousIDs[batchCollKey{jobID: jobID, collID: collID}]
}

func (m *BatchSnapshotManager) setPendingAmbiguous(jobID, collID int64) {
	m.pendingMu.Lock()
	defer m.pendingMu.Unlock()
	if m.ambiguousIDs == nil {
		m.ambiguousIDs = make(map[batchCollKey]bool)
	}
	m.ambiguousIDs[batchCollKey{jobID: jobID, collID: collID}] = true
}

func (m *BatchSnapshotManager) markReconciledAdopted(jobID, collID int64) {
	m.pendingMu.Lock()
	defer m.pendingMu.Unlock()
	if m.reconciledAdopted == nil {
		m.reconciledAdopted = make(map[batchCollKey]bool)
	}
	m.reconciledAdopted[batchCollKey{jobID: jobID, collID: collID}] = true
}

func (m *BatchSnapshotManager) listReconciledAdopted(jobID int64) map[int64]struct{} {
	m.pendingMu.Lock()
	defer m.pendingMu.Unlock()
	out := make(map[int64]struct{})
	for k := range m.reconciledAdopted {
		if k.jobID == jobID {
			out[k.collID] = struct{}{}
		}
	}
	return out
}

func (m *BatchSnapshotManager) listJobAmbiguousIDs(jobID int64) map[int64]int64 {
	m.pendingMu.Lock()
	defer m.pendingMu.Unlock()
	out := make(map[int64]int64)
	for k := range m.ambiguousIDs {
		if k.jobID == jobID {
			out[k.collID] = m.pendingIDs[k]
		}
	}
	return out
}

func (m *BatchSnapshotManager) clearPendingID(jobID, collID int64) {
	m.pendingMu.Lock()
	defer m.pendingMu.Unlock()
	key := batchCollKey{jobID: jobID, collID: collID}
	delete(m.pendingIDs, key)
	delete(m.ambiguousIDs, key)
}

func (m *BatchSnapshotManager) recordPendingOutcomes(jobID int64, outcomes map[int64]batchCollResult) {
	if len(outcomes) == 0 {
		return
	}
	m.pendingMu.Lock()
	defer m.pendingMu.Unlock()
	if m.pendingOutcomes == nil {
		m.pendingOutcomes = make(map[batchCollKey]batchCollResult)
	}
	for collID, res := range outcomes {
		m.pendingOutcomes[batchCollKey{jobID: jobID, collID: collID}] = res
	}
}

func (m *BatchSnapshotManager) listPendingOutcomes(jobID, cursor int64) map[int64]batchCollResult {
	m.pendingMu.Lock()
	defer m.pendingMu.Unlock()
	out := make(map[int64]batchCollResult)
	for k, res := range m.pendingOutcomes {
		if k.jobID == jobID && k.collID >= cursor {
			out[k.collID] = res
		}
	}
	return out
}

func (m *BatchSnapshotManager) getPendingTerminal(jobID int64) *datapb.BatchSnapshotJob {
	m.pendingMu.Lock()
	defer m.pendingMu.Unlock()
	if job := m.pendingTerminal[jobID]; job != nil {
		return proto.Clone(job).(*datapb.BatchSnapshotJob)
	}
	return nil
}

func (m *BatchSnapshotManager) setPendingTerminal(job *datapb.BatchSnapshotJob) {
	if job == nil {
		return
	}
	m.pendingMu.Lock()
	defer m.pendingMu.Unlock()
	if m.pendingTerminal == nil {
		m.pendingTerminal = make(map[int64]*datapb.BatchSnapshotJob)
	}
	m.pendingTerminal[job.JobId] = proto.Clone(job).(*datapb.BatchSnapshotJob)
}

func (m *BatchSnapshotManager) clearJobPendingIDs(jobID int64) {
	m.pendingMu.Lock()
	defer m.pendingMu.Unlock()
	for k := range m.pendingIDs {
		if k.jobID == jobID {
			delete(m.pendingIDs, k)
		}
	}
	for k := range m.ambiguousIDs {
		if k.jobID == jobID {
			delete(m.ambiguousIDs, k)
		}
	}
	for k := range m.reconciledAdopted {
		if k.jobID == jobID {
			delete(m.reconciledAdopted, k)
		}
	}
	for k := range m.pendingOutcomes {
		if k.jobID == jobID {
			delete(m.pendingOutcomes, k)
		}
	}
	delete(m.pendingTerminal, jobID)
}

// ReservePreBroadcastJob persists a Pending batch job without fences before the
// WAL broadcast starts so the compaction/refresh barrier is durable before any
// fast PChannel writes its fence. It does not wake the execution worker yet.
func (m *BatchSnapshotManager) ReservePreBroadcastJob(ctx context.Context, job *datapb.BatchSnapshotJob) error {
	m.jobLocks.Lock(job.JobId)
	defer m.jobLocks.Unlock(job.JobId)
	return m.save(ctx, job, true)
}

// ActivatePreBroadcastJob transitions an existing pre-broadcast reservation into
// a fenced Pending job under a per-job transition lock so concurrent checker
// expiration can never overwrite an acknowledged job. Missing reservations
// (already expired and recycled) are ignored rather than resurrected.
func (m *BatchSnapshotManager) ActivatePreBroadcastJob(ctx context.Context, job *datapb.BatchSnapshotJob) error {
	m.jobLocks.Lock(job.JobId)
	defer m.jobLocks.Unlock(job.JobId)
	existing := m.GetJob(job.JobId)
	if existing == nil {
		mlog.Warn(ctx, "ignoring CreateAllSnapshots ACK for missing or recycled batch job",
			mlog.FieldJobID(job.JobId))
		return nil
	}
	if !IsPreBroadcastBatchJob(existing) {
		return nil
	}
	activated := proto.Clone(existing).(*datapb.BatchSnapshotJob)
	activated.State = batchPending
	activated.CchannelFreezeTs = job.CchannelFreezeTs
	activated.PchannelFences = job.PchannelFences
	activated.TotalCollections = job.TotalCollections
	if activated.StartTime == 0 {
		activated.StartTime = job.StartTime
	}
	// Replace the short pre-broadcast lease with the full execution deadline.
	if job.DeadlineTime > 0 {
		activated.DeadlineTime = job.DeadlineTime
	}
	if err := m.save(ctx, activated, false); err != nil {
		return err
	}
	select {
	case m.wake <- struct{}{}:
	default:
	}
	return nil
}

// ExpirePreBroadcastJob transitions a pre-broadcast reservation to Failed once
// its deadline has passed, serialized against ActivatePreBroadcastJob.
func (m *BatchSnapshotManager) ExpirePreBroadcastJob(ctx context.Context, jobID int64, now uint64, reason string) error {
	return m.failPreBroadcastJob(ctx, jobID, now, reason, true)
}

// FailPreBroadcastJob immediately marks a pre-broadcast reservation Failed when
// the broadcast is known not to have been created (e.g. ErrBroadcastTaskNotCreated).
func (m *BatchSnapshotManager) FailPreBroadcastJob(ctx context.Context, jobID int64, now uint64, reason string) error {
	return m.failPreBroadcastJob(ctx, jobID, now, reason, false)
}

func (m *BatchSnapshotManager) failPreBroadcastJob(ctx context.Context, jobID int64, now uint64, reason string, requireDeadline bool) error {
	m.jobLocks.Lock(jobID)
	defer m.jobLocks.Unlock(jobID)
	existing := m.GetJob(jobID)
	if !IsPreBroadcastBatchJob(existing) {
		return nil
	}
	if requireDeadline && (existing.DeadlineTime == 0 || now < existing.DeadlineTime) {
		return nil
	}
	failed := proto.Clone(existing).(*datapb.BatchSnapshotJob)
	failed.State = batchFailed
	failed.EndTime = now
	failed.Reason = reason
	return m.save(ctx, failed, false)
}

func (m *BatchSnapshotManager) SubmitJob(ctx context.Context, job *datapb.BatchSnapshotJob) error {
	m.jobLocks.Lock(job.JobId)
	defer m.jobLocks.Unlock(job.JobId)
	if err := m.save(ctx, job, true); err != nil {
		return err
	}
	select {
	case m.wake <- struct{}{}:
	default:
	}
	return nil
}

func (m *BatchSnapshotManager) Start() {
	m.startOnce.Do(func() {
		m.wg.Add(1)
		go (&BatchSnapshotChecker{manager: m}).run()
	})
}

func (m *BatchSnapshotManager) Close() {
	m.cancel()
	m.startOnce.Do(func() {})
	m.wg.Wait()
}

func (m *BatchSnapshotManager) refreshReadyPChannels(
	ctx context.Context,
	fences map[string]*datapb.BatchSnapshotPChannelFence,
	ready map[string]bool,
) bool {
	if m.Checkpoints == nil {
		for pchannel := range fences {
			ready[pchannel] = true
		}
		return true
	}
	allReady := true
	for pchannel, fence := range fences {
		if ready[pchannel] {
			continue
		}
		cp, err := m.Checkpoints.GetConsumeCheckpoint(ctx, pchannel)
		if err != nil {
			mlog.Warn(ctx, "failed to read WAL checkpoint for batch snapshot fence",
				mlog.String("pchannel", pchannel), mlog.Err(err))
			allReady = false
			continue
		}
		if cp != nil && cp.GetRecoveryMagic() >= streamingpb.RecoveryMagicRecoveryStorageV2 && cp.GetTimeTick() >= fence.GetTimeTick() {
			ready[pchannel] = true
		} else {
			allReady = false
		}
	}
	return allReady
}

func (m *BatchSnapshotManager) collectionFencesReady(collID int64, fences map[string]*datapb.BatchSnapshotPChannelFence, ready map[string]bool) bool {
	if m.Checkpoints == nil {
		return true
	}
	coll := m.collections.GetCollection(collID)
	if coll == nil || !coll.IsCreated() {
		// Dropped or missing collections do not need to wait on a PChannel fence.
		return true
	}
	for _, vchannel := range coll.VChannelNames {
		pchannel := funcutil.ToPhysicalChannel(vchannel)
		if _, known := fences[pchannel]; !known {
			return true
		}
		if !ready[pchannel] {
			return false
		}
	}
	return true
}

// reconcileJobAmbiguousIDs resolves all remaining ambiguous snapshot IDs for
// jobID before the job can transition to a terminal state and release its name
// reservation. Both confirmed-absent (fenced) and adopted-committed IDs are
// cleared from ambiguousIDs immediately once durable in SnapshotMeta; adopted
// collection IDs are recorded in reconciledAdopted (and backed durably by
// SnapshotMeta under the job's reserved snapshot name) so persisted
// SucceededCollections is never mutated ahead of CursorCollectionId before the
// single terminal save.
func (m *BatchSnapshotManager) reconcileJobAmbiguousIDs(job *datapb.BatchSnapshotJob) error {
	remaining := m.listJobAmbiguousIDs(job.JobId)
	if len(remaining) == 0 {
		return nil
	}
	reconciler, ok := m.snapshots.(ambiguousSnapshotReconciler)
	if !ok {
		for collID := range remaining {
			m.clearPendingID(job.JobId, collID)
		}
		return nil
	}
	// Derive from m.ctx so Close() interrupts reconciliation promptly, while
	// sharing one total batchAmbiguousReconcileTimeout deadline across all IDs.
	reconcileCtx, cancel := context.WithTimeout(m.ctx, batchAmbiguousReconcileTimeout)
	defer cancel()

	var firstErr error
	for collID, snapshotID := range remaining {
		if err := reconcileCtx.Err(); err != nil {
			if firstErr == nil {
				firstErr = err
			}
			break
		}
		if snapshotID <= 0 {
			m.clearPendingID(job.JobId, collID)
			continue
		}
		adopted, err := reconciler.ReconcileCommittedSnapshot(reconcileCtx, collID, snapshotID)
		if err != nil {
			mlog.Warn(reconcileCtx, "failed to reconcile ambiguous batch snapshot before terminal transition",
				mlog.FieldJobID(job.JobId),
				mlog.FieldCollectionID(collID),
				mlog.Int64("snapshotID", snapshotID),
				mlog.Err(err))
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		if adopted {
			m.markReconciledAdopted(job.JobId, collID)
		}
		m.clearPendingID(job.JobId, collID)
	}
	return firstErr
}

// countPostCursorSucceeded returns the deduplicated count of succeeded
// collections at or above job.CursorCollectionId across in-memory
// outOfOrderDone, reconciled adoptions, and durably committed snapshots under
// the job's exclusively reserved snapshot name. Persisted SucceededCollections
// strictly tracks collections below CursorCollectionId until the single
// terminal save, so restarts after partial reconciliation never double-count.
func (m *BatchSnapshotManager) countPostCursorSucceeded(
	job *datapb.BatchSnapshotJob,
	outOfOrderDone map[int64]batchCollResult,
) int64 {
	succeeded := make(map[int64]struct{})
	for collID, res := range outOfOrderDone {
		if collID >= job.CursorCollectionId && res.outcome == batchOutcomeSucceeded {
			succeeded[collID] = struct{}{}
		}
	}
	for collID := range m.listReconciledAdopted(job.JobId) {
		if collID >= job.CursorCollectionId {
			succeeded[collID] = struct{}{}
		}
	}
	if lister, ok := m.snapshots.(committedSnapshotNameLister); ok && job.GetSnapshotName() != "" {
		for _, collID := range lister.ListCollectionIDsBySnapshotName(job.GetSnapshotName()) {
			if collID >= job.CursorCollectionId {
				succeeded[collID] = struct{}{}
			}
		}
	}
	return int64(len(succeeded))
}

type batchCollOutcome uint8

const (
	batchOutcomeSucceeded batchCollOutcome = iota + 1
	batchOutcomeSkipped
	batchOutcomeFailed
)

type batchCollResult struct {
	outcome batchCollOutcome
	reason  string
}

func applyBatchResult(job *datapb.BatchSnapshotJob, res batchCollResult) {
	switch res.outcome {
	case batchOutcomeSucceeded:
		job.SucceededCollections++
	case batchOutcomeSkipped:
		job.SkippedCollections++
	case batchOutcomeFailed:
		job.FailedCollections++
		if job.Reason == "" && res.reason != "" {
			job.Reason = res.reason
		}
	}
}

func (m *BatchSnapshotManager) execute(job *datapb.BatchSnapshotJob) error {
	if pending := m.getPendingTerminal(job.JobId); pending != nil {
		if err := m.save(m.ctx, pending, false); err != nil {
			return err
		}
		m.clearJobPendingIDs(job.JobId)
		return nil
	}
	ctx, cancel := context.WithDeadline(m.ctx, time.UnixMilli(int64(job.DeadlineTime)))
	defer cancel()
	if job.State == batchPending {
		job.State = batchExecuting
		if err := m.save(m.ctx, job, false); err != nil {
			return err
		}
	}
	timedOut := ctx.Err() != nil && m.ctx.Err() == nil
	if timedOut {
		// Deadline already passed: reconcile any remaining ambiguous commits
		// without re-enumerating all collections before releasing the snapshot name.
		if recErr := m.reconcileJobAmbiguousIDs(job); recErr != nil {
			return recErr
		}
		pendingOut := m.listPendingOutcomes(job.JobId, job.CursorCollectionId)
		var pendingNonSuccIDs []int64
		for id, res := range pendingOut {
			if res.outcome != batchOutcomeSucceeded {
				pendingNonSuccIDs = append(pendingNonSuccIDs, id)
			}
		}
		slices.Sort(pendingNonSuccIDs)
		for _, id := range pendingNonSuccIDs {
			applyBatchResult(job, pendingOut[id])
		}
		job.SucceededCollections += m.countPostCursorSucceeded(job, pendingOut)
		job.EndTime = uint64(time.Now().UnixMilli())
		job.State = batchFailed
		if job.Reason == "" {
			job.Reason = ctx.Err().Error()
		}
		m.setPendingTerminal(job)
		if err := m.save(m.ctx, job, false); err != nil {
			return err
		}
		m.clearJobPendingIDs(job.JobId)
		return nil
	}
	// Enumerate once per attempt. Re-read each collection before materializing.
	var ids []int64
	for _, coll := range m.collections.GetCollections() {
		if coll.IsCreated() && coll.ID >= job.CursorCollectionId && max(coll.CreatedAt, coll.RestoreCompletedTs) < job.CchannelFreezeTs {
			ids = append(ids, coll.ID)
		}
	}
	slices.Sort(ids)
	type materializeResult struct {
		ambiguous bool
	}
	pool := conc.NewPool[materializeResult](max(1, Params.DataCoordCfg.SnapshotBatchCreateConcurrency.GetAsInt()))
	defer pool.Release()
	fences := make(map[string]*datapb.BatchSnapshotPChannelFence, len(job.PchannelFences))
	for _, fence := range job.PchannelFences {
		fences[fence.Pchannel] = fence
	}
	readyPChannels := make(map[string]bool, len(fences))
	if len(ids) > 0 && !m.refreshReadyPChannels(ctx, fences, readyPChannels) {
		graceDeadline := time.Now().Add(batchFenceInitialGrace)
		wait := 100 * time.Millisecond
		for ctx.Err() == nil && !m.refreshReadyPChannels(ctx, fences, readyPChannels) {
			if len(readyPChannels) > 0 && time.Now().After(graceDeadline) {
				break
			}
			select {
			case <-ctx.Done():
			case <-time.After(wait):
			}
			wait = min(time.Second, wait*2)
		}
	}
	// Track outcomes completed ahead of a deferred collection (id >= CursorCollectionId)
	// in memory and fold them into persisted job counts only once CursorCollectionId
	// advances past them (or at terminal save). This guarantees a restart after a
	// partial out-of-order checkpoint never double-counts re-enumerated collections.
	outOfOrderDone := make(map[int64]batchCollResult)
	var deferred []int64
	deferredWait := 200 * time.Millisecond
	for (len(ids) > 0 || len(deferred) > 0) && ctx.Err() == nil {
		if len(ids) == 0 {
			if !m.refreshReadyPChannels(ctx, fences, readyPChannels) {
				anyReady := false
				for _, id := range deferred {
					if m.collectionFencesReady(id, fences, readyPChannels) {
						anyReady = true
						break
					}
				}
				if !anyReady {
					select {
					case <-ctx.Done():
						continue
					case <-time.After(deferredWait):
					}
					deferredWait = min(2*time.Second, deferredWait*2)
					continue
				}
			}
			deferredWait = 200 * time.Millisecond
			ids = deferred
			deferred = nil
		}
		chunkCap := max(1, Params.DataCoordCfg.SnapshotBatchCreateChunkSize.GetAsInt())
		chunk := make([]int64, 0, min(len(ids), chunkCap))
		consumed := 0
		for consumed < len(ids) && len(chunk) < chunkCap {
			id := ids[consumed]
			consumed++
			if m.collectionFencesReady(id, fences, readyPChannels) {
				chunk = append(chunk, id)
			} else {
				deferred = append(deferred, id)
			}
		}
		ids = ids[consumed:]
		if len(chunk) == 0 {
			continue
		}
		futures := make([]*conc.Future[materializeResult], 0, len(chunk))
		for _, id := range chunk {
			futures = append(futures, pool.Submit(func() (materializeResult, error) {
				ambiguous, err := m.materialize(ctx, job, id, fences)
				return materializeResult{ambiguous: ambiguous}, err
			}))
		}
		var ambiguousErr error
		chunkOutcomes := make(map[int64]batchCollResult, len(chunk))
		for idx, future := range futures {
			id := chunk[idx]
			res, outcome := future.Await()
			switch {
			case outcome == nil:
				chunkOutcomes[id] = batchCollResult{outcome: batchOutcomeSucceeded}
			case res.ambiguous:
				if ambiguousErr == nil {
					ambiguousErr = outcome
				}
			case errors.Is(outcome, merr.ErrCollectionNotFound):
				chunkOutcomes[id] = batchCollResult{outcome: batchOutcomeSkipped}
			case ctx.Err() != nil && m.ctx.Err() == nil && errors.Is(outcome, context.DeadlineExceeded):
				timedOut = true
			default:
				chunkOutcomes[id] = batchCollResult{
					outcome: batchOutcomeFailed,
					reason:  limitBatchReason(outcome.Error()),
				}
			}
		}
		if m.ctx.Err() != nil {
			return m.ctx.Err()
		}
		if ctx.Err() != nil {
			for id, res := range chunkOutcomes {
				outOfOrderDone[id] = res
			}
			timedOut = true
			break
		}
		if ambiguousErr != nil {
			// Do not advance the cursor past an unresolved ambiguous commit
			// (e.g. MetaKV timeout). Returning without checkpointing lets the
			// checker retry this chunk with the same job-scoped snapshotID so
			// SnapshotMeta can reconcile budget, GC protection, and cache state
			// before the job can finish or release its snapshot name.
			return ambiguousErr
		}
		// Compute the highest contiguous cursor strictly below any remaining
		// unready (deferred) or unvisited (ids) collection so restarts never
		// skip unvisited collections or double-count out-of-order completions.
		nextCursor := chunk[len(chunk)-1] + 1
		if len(deferred) > 0 && deferred[0] < nextCursor {
			nextCursor = deferred[0]
		}
		if len(ids) > 0 && ids[0] < nextCursor {
			nextCursor = ids[0]
		}
		if nextCursor < job.CursorCollectionId {
			nextCursor = job.CursorCollectionId
		}
		for id, res := range chunkOutcomes {
			outOfOrderDone[id] = res
		}
		// When both deferred and remaining ids are empty, every out-of-order
		// completion is now part of the contiguous finished prefix.
		if len(deferred) == 0 && len(ids) == 0 {
			for id := range outOfOrderDone {
				if id+1 > nextCursor {
					nextCursor = id + 1
				}
			}
		}
		var foldIDs []int64
		for id := range outOfOrderDone {
			if id < nextCursor {
				foldIDs = append(foldIDs, id)
			}
		}
		slices.Sort(foldIDs)
		for _, id := range foldIDs {
			applyBatchResult(job, outOfOrderDone[id])
			delete(outOfOrderDone, id)
		}
		cursorAdvanced := nextCursor > job.CursorCollectionId
		if cursorAdvanced {
			job.CursorCollectionId = nextCursor
		}
		done := job.SucceededCollections + job.SkippedCollections + job.FailedCollections + int64(len(outOfOrderDone))
		job.Progress = int32(min(int64(99), 100*done/max(int64(1), job.TotalCollections)))
		if cursorAdvanced {
			if err := m.save(m.ctx, job, false); err != nil {
				return err
			}
		}
		mlog.Info(m.ctx, "batch snapshot chunk processed",
			mlog.FieldJobID(job.JobId),
			mlog.String("snapshotName", job.SnapshotName),
			mlog.Int("chunkSize", len(chunk)),
			mlog.Int64("succeeded", job.SucceededCollections),
			mlog.Int64("skipped", job.SkippedCollections),
			mlog.Int64("failed", job.FailedCollections),
			mlog.Int("outOfOrderPending", len(outOfOrderDone)),
			mlog.Int32("progress", job.Progress))
	}
	if m.ctx.Err() != nil {
		return m.ctx.Err()
	}
	// Before entering any terminal state and releasing the snapshot name,
	// reconcile all remaining ambiguous commits so pendingProtections, MetaKV
	// budget, and (collectionID, name) uniqueness converge.
	if recErr := m.reconcileJobAmbiguousIDs(job); recErr != nil {
		m.recordPendingOutcomes(job.JobId, outOfOrderDone)
		return recErr
	}
	mergedOut := m.listPendingOutcomes(job.JobId, job.CursorCollectionId)
	for id, res := range outOfOrderDone {
		if id >= job.CursorCollectionId {
			mergedOut[id] = res
		}
	}
	var remainingDoneIDs []int64
	for id, res := range mergedOut {
		if res.outcome != batchOutcomeSucceeded {
			remainingDoneIDs = append(remainingDoneIDs, id)
		}
	}
	slices.Sort(remainingDoneIDs)
	for _, id := range remainingDoneIDs {
		applyBatchResult(job, mergedOut[id])
	}
	job.SucceededCollections += m.countPostCursorSucceeded(job, mergedOut)
	job.EndTime = uint64(time.Now().UnixMilli())
	switch {
	case timedOut || ((len(ids) > 0 || len(deferred) > 0) && ctx.Err() != nil):
		job.State = batchFailed
		job.Reason = ctx.Err().Error()
	default:
		// A collection dropped before enumeration has no live row to visit.
		job.SkippedCollections = max(job.SkippedCollections, job.TotalCollections-job.SucceededCollections-job.FailedCollections)
		job.TotalCollections = max(job.TotalCollections, job.SucceededCollections+job.SkippedCollections+job.FailedCollections)
		if job.FailedCollections > 0 {
			job.State = batchFailed
		} else {
			job.State = batchCompleted
			job.Reason = ""
			job.Progress = 100
		}
	}
	m.setPendingTerminal(job)
	if err := m.save(m.ctx, job, false); err != nil {
		return err
	}
	m.clearJobPendingIDs(job.JobId)
	mlog.Info(m.ctx, "batch snapshot job finished",
		mlog.FieldJobID(job.JobId),
		mlog.String("snapshotName", job.SnapshotName),
		mlog.String("state", job.State.String()),
		mlog.Int64("succeeded", job.SucceededCollections),
		mlog.Int64("skipped", job.SkippedCollections),
		mlog.Int64("failed", job.FailedCollections),
		mlog.String("reason", job.Reason))
	return nil
}

func limitBatchReason(reason string) string {
	runes := []rune(reason)
	return string(runes[:min(256, len(runes))])
}

type batchErrorClass int

const (
	// batchErrPermanent fails immediately without retrying (validation,
	// collection dropped, data integrity, or job context cancellation/deadline).
	batchErrPermanent batchErrorClass = iota
	// batchErrRetryable is a transient transport or availability failure that is
	// safe to retry with backoff.
	batchErrRetryable
	// batchErrAmbiguous indicates the catalog or storage write may have landed
	// even though the caller saw an error; retries reuse the manager's pending ID
	// to converge idempotently.
	batchErrAmbiguous
)

func classifyBatchMaterializeError(ctx context.Context, err error) batchErrorClass {
	if err == nil {
		return batchErrPermanent
	}
	if errors.Is(err, errAmbiguousSnapshotCommit) {
		return batchErrAmbiguous
	}
	if ctx.Err() != nil {
		return batchErrPermanent
	}
	if errors.Is(err, merr.ErrCollectionNotFound) ||
		errors.Is(err, merr.ErrParameterInvalid) ||
		errors.Is(err, merr.ErrDataIntegrity) ||
		errors.Is(err, merr.ErrServiceInternal) {
		return batchErrPermanent
	}
	if errors.Is(err, merr.ErrIoFailed) ||
		errors.Is(err, context.DeadlineExceeded) {
		return batchErrRetryable
	}
	if st, ok := status.FromError(err); ok {
		switch st.Code() {
		case codes.DeadlineExceeded, codes.Unknown, codes.Unavailable, codes.ResourceExhausted, codes.Aborted:
			return batchErrRetryable
		}
	}
	if merr.IsRetryableErr(err) ||
		errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF) {
		return batchErrRetryable
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return batchErrRetryable
	}
	return batchErrPermanent
}

func (m *BatchSnapshotManager) materialize(ctx context.Context, job *datapb.BatchSnapshotJob, id int64, fences map[string]*datapb.BatchSnapshotPChannelFence) (bool, error) {
	var err error
	var lastClass batchErrorClass
	snapshotID := m.getPendingID(job.JobId, id)
	wasAmbiguous := m.isPendingAmbiguous(job.JobId, id)
	for attempt := 0; attempt < 3; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return wasAmbiguous, ctx.Err()
			case <-time.After(time.Duration(attempt) * 100 * time.Millisecond):
			}
		}
		if err = ctx.Err(); err != nil {
			return wasAmbiguous, err
		}
		// If a previous attempt left an ambiguous commit, reconcile it before
		// checking live collection state so a concurrent DropCollection or
		// validation error cannot hide an already-committed snapshot, and a
		// confirmed absent record clears stale ambiguity instead of spinning.
		if wasAmbiguous && snapshotID > 0 {
			if reconciler, ok := m.snapshots.(ambiguousSnapshotReconciler); ok {
				adopted, recErr := reconciler.ReconcileCommittedSnapshot(ctx, id, snapshotID)
				if recErr != nil {
					return true, merr.Wrapf(recErr, "collection %d", id)
				}
				if adopted {
					m.clearPendingID(job.JobId, id)
					return false, nil
				}
				// ReconcileCommittedSnapshot fenced snapshotID to DELETING (or a
				// DELETING tombstone). Clear the fenced ID so the next attempt
				// allocates a fresh ID instead of hitting KeyNotExist until GC.
				wasAmbiguous = false
				m.clearPendingID(job.JobId, id)
				snapshotID = 0
			}
		}
		coll, errLookup := m.collections.GetCollectionOrNotFound(id)
		if errLookup != nil {
			if wasAmbiguous {
				return true, merr.Wrapf(errLookup, "collection %d", id)
			}
			m.clearPendingID(job.JobId, id)
			return false, errLookup
		}
		if !coll.IsCreated() {
			if wasAmbiguous {
				return true, merr.Wrapf(merr.WrapErrCollectionNotFound(id), "collection %d", id)
			}
			m.clearPendingID(job.JobId, id)
			return false, merr.WrapErrCollectionNotFound(id)
		}
		names := slices.Clone(coll.VChannelNames)
		slices.Sort(names)
		positions := make([]*msgpb.MsgPosition, 0, len(names))
		for _, name := range names {
			fence := fences[funcutil.ToPhysicalChannel(name)]
			if fence == nil {
				if wasAmbiguous {
					return true, merr.WrapErrServiceInternalMsg("collection %d missing snapshot fence for %s", id, name)
				}
				m.clearPendingID(job.JobId, id)
				return false, merr.WrapErrServiceInternalMsg("collection %d missing snapshot fence for %s", id, name)
			}
			positions = append(positions, &msgpb.MsgPosition{
				ChannelName: name,
				Timestamp:   fence.TimeTick,
				MsgID:       fence.MsgId,
				WALName:     fence.WalName,
			})
		}
		// Scope pending snapshot IDs to (jobID, collectionID): attempt 0 passes 0
		// so SnapshotManager skips AllocID if already committed, while retries in
		// the same job reuse the allocated ID for MetaKV/2PC reconciliation without
		// ever leaking it to a subsequent batch job under the same snapshot name.
		var allocatedID int64
		allocatedID, err = m.snapshots.CreateSnapshotIdempotent(ctx, snapshotID, id, job.SnapshotName, job.Description, job.CompactionProtectionSeconds, positions)
		if err == nil {
			m.clearPendingID(job.JobId, id)
			return false, nil
		}
		if allocatedID > 0 {
			snapshotID = allocatedID
			m.setPendingID(job.JobId, id, snapshotID)
		}
		lastClass = classifyBatchMaterializeError(ctx, err)
		if lastClass == batchErrAmbiguous {
			wasAmbiguous = true
			m.setPendingAmbiguous(job.JobId, id)
		}
		if lastClass == batchErrPermanent {
			if wasAmbiguous {
				return true, merr.Wrapf(err, "collection %d", id)
			}
			m.clearPendingID(job.JobId, id)
			return false, err
		}
	}
	if wasAmbiguous || lastClass == batchErrAmbiguous {
		mlog.Warn(ctx, "batch snapshot materialization ended with ambiguous commit outcome; retaining job-scoped snapshot ID for retry",
			mlog.FieldJobID(job.JobId),
			mlog.FieldCollectionID(id),
			mlog.Int64("snapshotID", snapshotID),
			mlog.String("snapshotName", job.SnapshotName),
			mlog.Err(err))
		return true, merr.Wrapf(err, "collection %d", id)
	}
	m.clearPendingID(job.JobId, id)
	return false, merr.Wrapf(err, "collection %d", id)
}
