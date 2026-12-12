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

package externalrefresh

import (
	"context"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Only returned after plan validation succeeded and a catalog batch could
// have landed. Keep keys, not the (potentially large) task result payloads.
type frozenPrepareWriteError struct {
	error
	baselineIDs []int64
	newSegments []*datapb.SegmentInfo
}

func (e *frozenPrepareWriteError) Unwrap() error { return e.error }

func prepareFrozenRefreshSegments(ctx context.Context, mt *meta.Meta, collectionID, jobID int64, superseded, kept []int64, incoming []*datapb.SegmentInfo) error {
	if len(superseded) == 0 && len(incoming) == 0 && len(kept) == 0 {
		return nil
	}
	var writeAttempted bool
	err := mt.UpdateSegmentsInfo(ctx, func(pack *meta.UpdateSegmentPack) bool {
		for _, id := range kept {
			s := pack.Meta.Segments.GetSegment(id)
			if s == nil || s.GetCollectionID() != collectionID || s.GetState() == commonpb.SegmentState_Dropped || s.GetIsInvisible() || s.GetPendingFrozenRefreshJobId() != 0 {
				return pack.Fail(merr.WrapErrServiceInternalMsg("invalid kept segment %d for frozen refresh %d", id, jobID))
			}
		}
		for _, id := range superseded {
			s := pack.Meta.Segments.GetSegment(id)
			if s == nil || s.GetCollectionID() != collectionID || !meta.IsFlushed(s) || s.GetIsInvisible() || (s.GetPendingFrozenRefreshJobId() != 0 && s.GetPendingFrozenRefreshJobId() != jobID) {
				return pack.Fail(merr.WrapErrServiceInternalMsg("invalid superseded segment %d for frozen refresh %d", id, jobID))
			}
			if !meta.IsFrozenRefreshSupersededForJob(s, jobID) {
				pack.Get(id).PendingFrozenRefreshJobId = jobID
			}
		}
		for _, seg := range incoming {
			id := seg.GetID()
			if existing := pack.Meta.Segments.GetSegment(id); existing != nil {
				if meta.IsFrozenRefreshCandidateForJob(existing, jobID) && meta.IsFlushed(existing) && externalRefreshNewSegmentAlreadyApplied(existing, seg) {
					continue
				}
				return pack.Fail(merr.WrapErrServiceInternalMsg("new frozen refresh segment %d collides with existing metadata", id))
			}
			// Normalization owns this clone independently of the task result.
			seg.IsInvisible = true
			seg.PendingFrozenRefreshJobId = jobID
			s := meta.NewSegmentInfo(seg)
			pack.Segments[id] = s
			pack.Increments[id] = metastore.BinlogsIncrement{Segment: seg}
			pack.MetricMutation.AddNewSeg(s.GetState(), s.GetLevel(), s.GetIsSorted(), s.GetStorageVersion(), meta.SegmentMetricFormatLabel(s), s.GetNumOfRows())
		}
		writeAttempted = len(pack.Segments) != 0
		return true
	})
	if err == nil || !writeAttempted {
		return err
	}
	partial := &frozenPrepareWriteError{error: err, baselineIDs: superseded}
	for _, seg := range incoming {
		partial.newSegments = append(partial.newSegments, &datapb.SegmentInfo{ID: seg.GetID(), CollectionID: collectionID, PartitionID: seg.GetPartitionID()})
	}
	return partial
}

func commitFrozenRefreshSegments(ctx context.Context, mt *meta.Meta, collectionID, jobID int64) error {
	return settleFrozenRefreshSegments(ctx, mt, collectionID, jobID, true, nil)
}

func abortFrozenRefreshSegments(ctx context.Context, mt *meta.Meta, collectionID, jobID int64, fallbackBaselineIDs []int64, fallbackNewSegments []*datapb.SegmentInfo) error {
	for _, seg := range fallbackNewSegments {
		if mt.Catalog != nil && mt.GetSegment(ctx, seg.GetID()) == nil {
			if err := mt.Catalog.DropSegment(ctx, seg); err != nil {
				return err
			}
		}
	}
	return settleFrozenRefreshSegments(ctx, mt, collectionID, jobID, false, fallbackBaselineIDs)
}

func settleFrozenRefreshSegments(ctx context.Context, mt *meta.Meta, collectionID, jobID int64, commit bool, fallbackBaselineIDs []int64) error {
	if jobID == 0 {
		return merr.WrapErrServiceInternalMsg("cannot settle frozen refresh with zero job ID")
	}
	return mt.UpdateSegmentsInfo(ctx, func(pack *meta.UpdateSegmentPack) bool {
		for _, id := range fallbackBaselineIDs {
			s := pack.Meta.Segments.GetSegment(id)
			if s != nil && s.GetCollectionID() == collectionID && meta.IsFlushed(s) && !s.GetIsInvisible() && s.GetPendingFrozenRefreshJobId() == 0 {
				// Re-persist the untagged memory image over an ambiguous KV write.
				pack.Get(id)
			}
		}
		for _, s := range pack.Meta.Segments.GetSegmentsBySelector(meta.WithCollection(collectionID)) {
			if s.GetPendingFrozenRefreshJobId() != jobID {
				continue
			}
			seg := pack.Get(s.GetID())
			if seg.GetState() != commonpb.SegmentState_Dropped {
				retire := (commit && meta.IsFrozenRefreshSuperseded(seg)) || (!commit && meta.IsFrozenRefreshCandidate(seg))
				if retire {
					// Sets DroppedAt at retirement, including on startup replay.
					meta.UpdateSegStateAndPrepareMetrics(seg, commonpb.SegmentState_Dropped, pack.MetricMutation)
				} else if commit {
					seg.IsInvisible = false
				}
			}
			seg.PendingFrozenRefreshJobId = 0
		}
		return true
	})
}

func abortFrozenRefreshJob(ctx context.Context, mt *meta.Meta, jobs *ExternalCollectionRefreshMeta, job *datapb.ExternalCollectionRefreshJob) (bool, error) {
	var fallback frozenPrepareWriteError
	if job.GetIndexWaitStartedTime() == 0 {
		if partial, ok := jobs.partialPrepares.Get(job.GetJobId()); ok {
			fallback = *partial
		}
	}
	if err := abortFrozenRefreshSegments(ctx, mt, job.GetCollectionId(), job.GetJobId(), fallback.baselineIDs, fallback.newSegments); err != nil {
		return false, err
	}
	jobs.partialPrepares.Remove(job.GetJobId())
	if err := jobs.ClearTaskResultsByJobID(job.GetJobId()); err != nil {
		return false, err
	}
	return jobs.FinishFrozenRefreshAbort(job.GetJobId())
}

// ReconcileFrozenRefreshJobs runs after KV reload and before DataCoord starts
// serving any snapshots. Preparing and Waiting are safe to expose as loaded.
func ReconcileFrozenRefreshJobs(ctx context.Context, mt *meta.Meta, jobs *ExternalCollectionRefreshMeta) error {
	for _, job := range jobs.GetAllJobs() {
		if frozenJobTerminal(job) {
			continue
		}
		switch job.GetFrozenRefreshPhase() {
		case frozenCommitting:
			if err := commitFrozenRefreshSegments(ctx, mt, job.GetCollectionId(), job.GetJobId()); err != nil {
				return err
			}
		case frozenAborting:
			if _, err := abortFrozenRefreshJob(ctx, mt, jobs, job); err != nil {
				return err
			}
		}
	}
	return nil
}

func (c *externalCollectionRefreshChecker) driveFrozenRefresh(jobID int64) {
	jobs := c.refreshMeta
	jobs.frozenDriver.Lock(jobID)
	defer jobs.frozenDriver.Unlock(jobID)
	if err := c.advanceFrozenRefresh(jobID); err != nil {
		mlog.Warn(c.ctx, "frozen refresh will retry", mlog.FieldJobID(jobID), mlog.Err(err))
	}
}

// Drive consecutive phases while possible. Each decision reads the persisted
// phase; a failed write leaves the job at its last durable checkpoint.
func (c *externalCollectionRefreshChecker) advanceFrozenRefresh(jobID int64) error {
	jobs := c.refreshMeta
	for {
		job := jobs.GetJob(jobID)
		if job == nil || frozenJobTerminal(job) {
			return nil
		}
		var changed bool
		var err error
		switch job.GetFrozenRefreshPhase() {
		case frozenNone:
			changed, err = jobs.BeginFrozenRefreshPrepare(jobID)
		case frozenPreparing:
			if locked, reason := jobs.LockedFrozenRefreshDecision(jobID); locked == frozenAborting {
				changed, err = jobs.BeginFrozenRefreshAbort(jobID, reason)
				break
			}
			// Collection metadata reloads asynchronously after restart. Refill
			// the cache used by normalization before replaying segment writes.
			if c.mt.GetCollection(job.GetCollectionId()) == nil && c.collectionGetter != nil {
				if _, err := c.collectionGetter(c.ctx, job.GetCollectionId()); err != nil {
					return err
				}
			}
			if err := c.applyJobInfo(c.ctx, job); err != nil {
				var partial *frozenPrepareWriteError
				if errors.As(err, &partial) {
					jobs.partialPrepares.Insert(jobID, partial)
					return err
				}
				// The plan and segment validations return internal or integrity
				// errors. A transient error reading the durable task result can retry.
				if !errors.Is(err, merr.ErrServiceInternal) && !isTerminalFrozenRefreshError(err) {
					return err
				}
				changed, err = jobs.BeginFrozenRefreshAbort(jobID, err.Error())
				if err != nil || !changed {
					return err
				}
				continue
			}
			changed, err = jobs.MarkFrozenRefreshWaiting(jobID)
			if changed {
				jobs.partialPrepares.Remove(jobID)
				if clearErr := jobs.ClearTaskResultsByJobID(jobID); clearErr != nil {
					mlog.Warn(c.ctx, "failed to clear staged refresh results", mlog.FieldJobID(jobID), mlog.Err(clearErr))
				}
			}
		case frozenWaiting:
			if locked, reason := jobs.LockedFrozenRefreshDecision(jobID); locked == frozenCommitting {
				changed, err = jobs.BeginFrozenRefreshCommit(jobID)
				break
			} else if locked == frozenAborting {
				changed, err = jobs.BeginFrozenRefreshAbort(jobID, reason)
				break
			}
			if c.mt == nil || c.mt.ValidateNoRawDataRefreshReady == nil {
				return nil
			}
			readyErr := c.mt.ValidateNoRawDataRefreshReady(c.ctx, job.GetCollectionId(), jobID)
			switch {
			case readyErr == nil:
				changed, err = jobs.BeginFrozenRefreshCommit(jobID)
			case isTerminalFrozenRefreshError(readyErr):
				changed, err = jobs.BeginFrozenRefreshAbort(jobID, readyErr.Error())
			default:
				if c.indexMeta != nil {
					c.indexWaitDone(job)
				}
				return nil
			}
		case frozenCommitting:
			if err := commitFrozenRefreshSegments(c.ctx, c.mt, job.GetCollectionId(), jobID); err != nil {
				return err
			}
			if c.publishSchema != nil {
				if err := c.publishSchema(c.ctx, job); err != nil {
					return err
				}
			}
			c.finishAfterIndexWait(job)
			return nil
		case frozenAborting:
			changed, err = abortFrozenRefreshJob(c.ctx, c.mt, jobs, job)
			if changed && c.onJobFailed != nil {
				c.onJobFailed(jobID)
			}
			return err
		default:
			return merr.WrapErrServiceInternalMsg("unknown frozen refresh phase %d", job.GetFrozenRefreshPhase())
		}
		if err != nil || !changed {
			return err
		}
	}
}
