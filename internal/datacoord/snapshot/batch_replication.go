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
	"math"
	"slices"
	"time"

	"github.com/cockroachdb/errors"
	"golang.org/x/sync/errgroup"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/replicateutil"
)

// BatchReplication connects the job worker to primary admission and the
// collection-local StorageV3 view used by the ordered callback on both roles.
type BatchReplication struct {
	Role          func(context.Context) (replicateutil.Role, bool, error)
	Allocator     allocator.Allocator
	IndexMeta     *index.IndexMeta
	ValidateBases func(context.Context, int64) error
	PinView       func(context.Context, int64, []*msgpb.MsgPosition) (map[string]*message.AppendResult, func(), error)
}

// Each page also carries the collection and snapshot resource keys. Bound
// the encoded header and the number of DDL operations one page can delay.
const maxReplicatedBatchChunk = 64

// publishChunks enumerates once per attempt. Creation is ordered on the
// CChannel. Restore publication is local, so only the primary's exclusions
// at admission decide membership, including when a secondary takes over.
func (m *BatchSnapshotManager) publishChunks(job *datapb.BatchSnapshotJob) error {
	role, _, err := m.Replication.Role(m.ctx)
	if err != nil {
		return err
	}
	if role == replicateutil.RoleSecondary {
		return broadcast.ErrNotPrimary
	}
	var ids []int64
	for _, coll := range m.collections.GetAllCollections() {
		if coll.ID < job.CursorCollectionId || coll.CreatedAt >= job.CchannelFreezeTs ||
			(!coll.IsCreated() && !coll.IsRestoring() && !coll.IsRestoreFailed()) {
			continue
		}
		if _, excluded := slices.BinarySearch(job.ExcludedRestoreIds, coll.ID); !excluded {
			ids = append(ids, coll.ID)
		}
	}
	slices.Sort(ids)
	for {
		if err := m.ctx.Err(); err != nil {
			return err
		}
		n := min(maxReplicatedBatchChunk, len(ids))
		if err := m.publishChunk(job, ids[:n], n == len(ids)); err != nil {
			return err
		}
		next := m.GetJob(job.JobId)
		if next == nil || next.State == batchCompleted || next.State == batchFailed {
			return nil
		}
		// Broadcast retains the job key across ambiguous outcomes. A new
		// attempt may have waited behind the previous durable callback.
		if n == 0 || next.CursorCollectionId != ids[n-1]+1 {
			return merr.WrapErrServiceNotReadyMsg("batch snapshot job %d cursor changed during publication", job.JobId)
		}
		job, ids = next, ids[n:]
	}
}

func (m *BatchSnapshotManager) publishChunk(job *datapb.BatchSnapshotJob, ids []int64, last bool) error {
	// Collection zero is reserved for ordering all pages and the terminal
	// decision on a replica, even when successive pages have disjoint tables.
	keys := []message.ResourceKey{message.NewExclusiveSnapshotNameResourceKey(0, job.SnapshotName)}
	candidates := make([]*meta.CollectionInfo, 0, len(ids))
	for _, id := range ids {
		coll := m.collections.GetCollection(id)
		if coll == nil || coll.IsDropped() {
			continue
		}
		candidates = append(candidates, coll)
		keys = append(keys, message.NewSharedDBNameResourceKey(coll.DatabaseName),
			message.NewExclusiveCollectionNameResourceKey(coll.DatabaseName, coll.Schema.GetName()),
			message.NewExclusiveSnapshotNameResourceKey(id, job.SnapshotName))
	}
	// This checks the role again after admission, before allocating IDs.
	b, err := broadcast.StartBroadcastWithResourceKeys(m.ctx, keys...)
	if err != nil {
		return err
	}
	defer b.Close()
	current := m.GetJob(job.JobId)
	if current == nil || current.CursorCollectionId != job.CursorCollectionId ||
		(current.State != batchPending && current.State != batchExecuting) {
		return nil
	}
	chunk := &messagespb.BatchSnapshotChunk{ExpectedCursor: job.CursorCollectionId, Last: last}
	if uint64(time.Now().UnixMilli()) >= job.DeadlineTime {
		chunk.TimedOut, chunk.Last = true, true
	} else if len(ids) > 0 {
		chunk.NextCursor = ids[len(ids)-1] + 1
		chunk.Skipped = int64(len(ids) - len(candidates))
		for _, candidate := range candidates {
			err := m.validateChunkMember(job, candidate)
			switch {
			case err == nil:
				chunk.CollectionIds = append(chunk.CollectionIds, candidate.ID)
			case errors.Is(err, merr.ErrCollectionNotFound), index.IsPKIndexRejection(err):
				chunk.Skipped++
			case errors.Is(err, merr.ErrDataIntegrity), errors.Is(err, merr.ErrOperationNotSupported):
				chunk.Failed++
				if chunk.Reason == "" {
					chunk.Reason = limitBatchReason(err.Error())
				}
			default:
				return err
			}
		}
		if n := int64(len(chunk.CollectionIds)); n > 0 {
			start, end, err := allocator.AllocNWithContext(m.ctx, m.Replication.Allocator, n)
			if err != nil {
				return err
			}
			if start <= 0 || end <= start || end-start != n {
				return merr.WrapErrServiceInternalMsg("invalid snapshot ID reservation for job %d", job.JobId)
			}
			chunk.FirstSnapshotId = start
		}
	}
	_, err = b.Broadcast(m.ctx, message.NewCreateAllSnapshotsMessageBuilderV2().
		WithHeader(&message.CreateAllSnapshotsMessageHeader{JobId: job.JobId}).
		WithBody(&message.CreateAllSnapshotsMessageBody{Chunk: chunk}).
		WithControlChannelBroadcast().MustBuildBroadcast())
	return err
}

func (m *BatchSnapshotManager) validateChunkMember(job *datapb.BatchSnapshotJob, prior *meta.CollectionInfo) error {
	coll := m.collections.GetCollection(prior.ID)
	if coll == nil || coll.IsDropped() || coll.IsRestoreFailed() {
		return merr.WrapErrCollectionNotFound(prior.ID)
	}
	if !coll.IsCreated() || coll.DatabaseName != prior.DatabaseName || coll.Schema.GetName() != prior.Schema.GetName() {
		return merr.WrapErrServiceNotReadyMsg("waiting for stable collection %d during batch admission", prior.ID)
	}
	if err := m.checkCollection(job.SnapshotName, coll.ID); err != nil {
		return err
	}
	if index.HasLivePKIndex(m.Replication.IndexMeta, coll.ID) {
		return index.ErrPKIndexRejects("snapshot", coll.ID)
	}
	return m.Replication.ValidateBases(m.ctx, coll.ID)
}

// ApplyChunk runs in AckAll order and never advances past an ambiguous
// snapshot write. A retry reuses every generation and its original fence.
func (m *BatchSnapshotManager) ApplyChunk(ctx context.Context, id int64, chunk *messagespb.BatchSnapshotChunk) error {
	m.jobLocks.Lock(id)
	defer m.jobLocks.Unlock(id)
	job := m.GetJob(id)
	// The admission owns ExclusiveCluster. A missing job after that callback
	// is a replay after terminal GC. Never create a job from a page.
	if job == nil || job.State == batchCompleted || job.State == batchFailed || chunk.GetExpectedCursor() < job.CursorCollectionId {
		return nil
	}
	if err := validateBatchChunk(job, chunk); err != nil {
		return err
	}
	fences := make(map[string]*datapb.BatchSnapshotPChannelFence, len(job.PchannelFences))
	for _, fence := range job.PchannelFences {
		fences[fence.Pchannel] = fence
	}
	outcomes := make([]batchCollResult, len(chunk.CollectionIds))
	var group errgroup.Group
	concurrency := min(maxReplicatedBatchChunk, Params.DataCoordCfg.SnapshotBatchCreateConcurrency.GetAsInt())
	group.SetLimit(concurrency)
	start := time.Now()
	chunkCtx, counts := observeBatchWrites(ctx)
	for i, collectionID := range chunk.CollectionIds {
		group.Go(func() error {
			result, err := m.applyChunkMember(chunkCtx, job, collectionID, chunk.FirstSnapshotId+int64(i), fences)
			outcomes[i] = result
			return err
		})
	}
	if err := group.Wait(); err != nil {
		return err
	}
	advanceBatchChunk(job, chunk, outcomes)
	if err := m.save(ctx, job, false); err != nil {
		return err
	}
	logBatchChunk(ctx, job, len(outcomes), concurrency, 0, start, counts)
	return nil
}

func validateBatchChunk(job *datapb.BatchSnapshotJob, chunk *messagespb.BatchSnapshotChunk) error {
	emptyFinal := chunk.GetLast() && chunk.GetNextCursor() == 0 && len(chunk.GetCollectionIds()) == 0
	if chunk == nil || !job.Replicated || chunk.ExpectedCursor != job.CursorCollectionId ||
		(chunk.NextCursor <= chunk.ExpectedCursor && !emptyFinal) ||
		(chunk.TimedOut && (!emptyFinal || chunk.Skipped != 0 || chunk.Failed != 0)) {
		return merr.WrapErrDataIntegrityMsg("invalid snapshot chunk at cursor %d for job %d", chunk.GetExpectedCursor(), job.JobId)
	}
	remaining := min(int64(maxReplicatedBatchChunk), job.TotalCollections-job.SucceededCollections-job.SkippedCollections-job.FailedCollections)
	if chunk.Skipped < 0 || chunk.Skipped > remaining || chunk.Failed < 0 || chunk.Failed > remaining-chunk.Skipped ||
		int64(len(chunk.CollectionIds)) > remaining-chunk.Skipped-chunk.Failed {
		return merr.WrapErrDataIntegrityMsg("invalid snapshot chunk counts for job %d", job.JobId)
	}
	for i, collectionID := range chunk.CollectionIds {
		_, excluded := slices.BinarySearch(job.ExcludedRestoreIds, collectionID)
		if excluded || collectionID <= 0 || collectionID < chunk.ExpectedCursor || collectionID >= chunk.NextCursor ||
			(i > 0 && collectionID <= chunk.CollectionIds[i-1]) ||
			chunk.FirstSnapshotId <= 0 || chunk.FirstSnapshotId > math.MaxInt64-int64(i) {
			return merr.WrapErrDataIntegrityMsg("invalid snapshot generation at index %d for job %d", i, job.JobId)
		}
	}
	return nil
}

func advanceBatchChunk(job *datapb.BatchSnapshotJob, chunk *messagespb.BatchSnapshotChunk, outcomes []batchCollResult) {
	job.State = batchExecuting
	job.CursorCollectionId = max(job.CursorCollectionId, chunk.NextCursor)
	job.SkippedCollections += chunk.Skipped
	job.FailedCollections += chunk.Failed
	if job.Reason == "" {
		job.Reason = chunk.Reason
	}
	for _, result := range outcomes {
		applyBatchResult(job, result)
	}
	done := job.SucceededCollections + job.SkippedCollections + job.FailedCollections
	job.Progress = int32(min(int64(99), 100*done/max(int64(1), job.TotalCollections)))
	if chunk.Last {
		job.EndTime = uint64(time.Now().UnixMilli())
		if chunk.TimedOut {
			job.State, job.Reason = batchFailed, context.DeadlineExceeded.Error()
		} else {
			// A drop may remove a member before the primary enumerates it.
			job.SkippedCollections += max(int64(0), job.TotalCollections-done)
			if job.FailedCollections > 0 {
				job.State = batchFailed
			} else {
				job.State, job.Progress = batchCompleted, 100
			}
		}
	}
}

func (m *BatchSnapshotManager) applyChunkMember(ctx context.Context, job *datapb.BatchSnapshotJob, id, generation int64, fences map[string]*datapb.BatchSnapshotPChannelFence) (batchCollResult, error) {
	coll := m.collections.GetCollection(id)
	if skip, err := coll.CheckRestoreDDL(ctx, message.MessageTypeCreateAllSnapshots); err != nil || skip {
		return batchCollResult{outcome: batchOutcomeSkipped}, err
	}
	if !coll.IsCreated() || index.HasLivePKIndex(m.Replication.IndexMeta, id) {
		return batchCollResult{outcome: batchOutcomeSkipped}, nil
	}
	if err := m.checkCollection(job.SnapshotName, id); err != nil {
		if errors.Is(err, merr.ErrCollectionNotFound) {
			return batchCollResult{outcome: batchOutcomeSkipped}, nil
		}
		return batchCollResult{outcome: batchOutcomeFailed, reason: limitBatchReason(err.Error())}, nil
	}
	positions, err := batchSnapshotPositions(coll, fences)
	if err != nil {
		return batchCollResult{}, err
	}
	acks, release, err := m.Replication.PinView(ctx, id, positions)
	if err != nil {
		return batchCollResult{}, err
	}
	defer release()
	header := &message.CreateSnapshotMessageHeader{
		CollectionId: id, SnapshotId: generation, Name: job.SnapshotName, Description: job.Description,
		CompactionProtectionSeconds: job.CompactionProtectionSeconds,
	}
	_, err = m.snapshots.CreateSnapshotFromAck(ctx, header, positions, acks, true)
	// Match single-snapshot replay: retry storage and catalog failures with
	// the same identity. An unsupported base cannot improve on replay.
	if errors.Is(err, merr.ErrOperationNotSupported) && !errors.Is(err, errAmbiguousSnapshotCommit) {
		return batchCollResult{outcome: batchOutcomeFailed, reason: limitBatchReason(err.Error())}, nil
	}
	return batchCollResult{outcome: batchOutcomeSucceeded}, err
}
