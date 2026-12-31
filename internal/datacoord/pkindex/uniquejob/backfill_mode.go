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

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/datacoord/pkindex/manifest"
	"github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/sst"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/replicateutil"
)

type backfillMode struct {
	c *Controller
}

var _ ModeStrategy = (*backfillMode)(nil)

func newBackfillMode(c *Controller) *backfillMode {
	return &backfillMode{c: c}
}

func (b *backfillMode) allVChannelsPrepared(job *pkindexpb.PKUniqueJobMeta) bool {
	if len(job.GetVchannels()) == 0 {
		return false
	}
	for _, vcState := range job.GetVchannels() {
		if vcState.GetCutTimestamp() == 0 || vcState.GetVchannelSourceDataVersion() == nil {
			return false
		}
	}
	return true
}

func (b *backfillMode) allVChannelsActivated(job *pkindexpb.PKUniqueJobMeta) bool {
	if len(job.GetVchannels()) == 0 {
		return false
	}
	for _, vcState := range job.GetVchannels() {
		if !vcState.GetActivated() {
			return false
		}
	}
	return true
}

func (b *backfillMode) replicationRole(ctx context.Context) (replicateutil.Role, error) {
	if b.c.deps.GetReplicationRole == nil {
		return replicateutil.RolePrimary, nil
	}
	role, _, err := b.c.deps.GetReplicationRole(ctx)
	if err != nil {
		return replicateutil.RolePrimary, err
	}
	return role, nil
}

// PrepareBroadcast establishes per-vchannel T_cut and AckBarrier-pinned
// DataVersion. On Primary it broadcasts PreparePKIndexBackfill; on Secondary
// it waits for the replicated PreparePKIndexBackfillV2AckCallback to populate
// cut_timestamp and vchannel_source_data_version.
func (b *backfillMode) PrepareBroadcast(ctx context.Context, job *pkindexpb.PKUniqueJobMeta) error {
	if b.allVChannelsPrepared(job) {
		return nil
	}
	role, err := b.replicationRole(ctx)
	if err != nil {
		return merr.WrapErrServiceUnavailableErr(err, "resolve replication role before PreparePKIndexBackfill")
	}
	if role != replicateutil.RolePrimary {
		return merr.WrapErrServiceNotReadyMsg("secondary cluster waiting for replicated PreparePKIndexBackfill for job %d", job.GetJobId())
	}
	if b.c.deps.Broadcaster == nil {
		return merr.WrapErrServiceUnavailableMsg("backfill broadcaster is not initialized")
	}
	if err := b.c.deps.Broadcaster.BroadcastPreparePKIndexBackfill(ctx, job.GetCollectionId(), job.GetFieldId(), job.GetIndexId(), job.GetJobId()); err != nil {
		return err
	}
	updated := b.c.meta.GetJob(job.GetJobId())
	if updated == nil {
		return merr.WrapErrServiceNotReadyMsg("pk unique job %d disappeared after PreparePKIndexBackfill", job.GetJobId())
	}
	if updated.GetState() == pkindexpb.PKJobState_PK_JOB_STATE_FAILED {
		return nil
	}
	if updated.GetFailCode() != 0 {
		return errorFromFailCode(updated.GetFailCode(), updated.GetFailReason())
	}
	if !b.allVChannelsPrepared(updated) {
		return merr.WrapErrServiceNotReadyMsg("PreparePKIndexBackfill ack state not yet visible for job %d", job.GetJobId())
	}
	return nil
}

// OnZeroSegments handles the 0-segment (or 0-live-row) fast path by clearing
// R_base outputs and advancing directly to INSTALLING.
func (b *backfillMode) OnZeroSegments(_ context.Context, job *pkindexpb.PKUniqueJobMeta) (pkindexpb.PKJobState, error) {
	for _, vcState := range job.GetVchannels() {
		vcState.RBaseOutputs = nil
	}
	return pkindexpb.PKJobState_PK_JOB_STATE_INSTALLING, nil
}

// OnMergeCompleted validates and persists ascending non-overlapping R_base
// SSTRefs (sorted_run_id = 1) per vchannel BEFORE advancing to INSTALLING so
// InstallBase crash retries are strictly idempotent.
func (b *backfillMode) OnMergeCompleted(ctx context.Context, job *pkindexpb.PKUniqueJobMeta, tasks []*pkindexpb.PKTaskMeta) (pkindexpb.PKJobState, error) {
	byVC := make(map[string][]*pkindexpb.PKTaskMeta)
	for _, t := range tasks {
		if t.GetKind() != pkindexpb.PKTaskKind_PK_TASK_KIND_RANGE_MERGE {
			continue
		}
		byVC[t.GetVchannel()] = append(byVC[t.GetVchannel()], t)
	}

	for _, vc := range sortedKeys(job.GetVchannels()) {
		vcState := job.Vchannels[vc]
		vcTasks := byVC[vc]
		slices.SortFunc(vcTasks, func(a, b *pkindexpb.PKTaskMeta) int {
			return cmp.Compare(a.GetRangeMerge().GetReducerIndex(), b.GetRangeMerge().GetReducerIndex())
		})
		var outputs []*pkindexpb.SSTRef
		for _, t := range vcTasks {
			res := t.GetRangeMerge().GetResult()
			if res == nil {
				continue
			}
			outputs = append(outputs, res.GetRBaseOutputs()...)
		}
		if err := validateRBaseOutputs(vc, outputs); err != nil {
			return job.GetState(), err
		}
		vcState.RBaseOutputs = outputs
	}

	if err := b.c.meta.SaveJob(ctx, job); err != nil {
		return job.GetState(), err
	}
	return pkindexpb.PKJobState_PK_JOB_STATE_INSTALLING, nil
}

func validateRBaseOutputs(vchannel string, outputs []*pkindexpb.SSTRef) error {
	var prev *pkindexpb.SSTRef
	for i, ref := range outputs {
		if ref.GetId() <= 0 {
			return merr.WrapErrDataIntegrityMsg("backfill R_base output %d on %s has non-positive id %d", i, vchannel, ref.GetId())
		}
		if ref.GetSortedRunId() != 1 {
			return merr.WrapErrDataIntegrityMsg("backfill R_base output %d on %s has sorted_run_id %d, want 1", ref.GetId(), vchannel, ref.GetSortedRunId())
		}
		if ref.GetNumEntries() <= 0 || ref.GetSize() <= 0 {
			return merr.WrapErrDataIntegrityMsg("backfill R_base output %d on %s has non-positive entries (%d) or size (%d)",
				ref.GetId(), vchannel, ref.GetNumEntries(), ref.GetSize())
		}
		if sst.Comparer.Compare(ref.GetMinKey(), ref.GetMaxKey()) > 0 {
			return merr.WrapErrDataIntegrityMsg("backfill R_base output %d on %s has min_key > max_key", ref.GetId(), vchannel)
		}
		if prev != nil && sst.Comparer.Compare(prev.GetMaxKey(), ref.GetMinKey()) >= 0 {
			return merr.WrapErrDataIntegrityMsg("backfill R_base outputs %d and %d overlap or are unsorted on %s",
				prev.GetId(), ref.GetId(), vchannel)
		}
		prev = ref
	}
	return nil
}

// StepPostMerge drives INSTALLING -> PREWARMING -> ACTIVATING -> COMPLETED.
// It NEVER mutates model.Index.State directly: ActivatePKIndexV2AckCallback is
// the sole mutator of model.Index.State during activation for CDC symmetry.
func (b *backfillMode) StepPostMerge(ctx context.Context, job *pkindexpb.PKUniqueJobMeta) (pkindexpb.PKJobState, bool, error) {
	switch job.GetState() {
	case pkindexpb.PKJobState_PK_JOB_STATE_INSTALLING:
		return b.stepInstalling(ctx, job)
	case pkindexpb.PKJobState_PK_JOB_STATE_PREWARMING:
		return b.stepPrewarming(ctx, job)
	case pkindexpb.PKJobState_PK_JOB_STATE_ACTIVATING:
		return b.stepActivating(ctx, job)
	default:
		return job.GetState(), false, merr.WrapErrServiceInternalMsg("unexpected backfill post-merge state %s for job %d", job.GetState(), job.GetJobId())
	}
}

func (b *backfillMode) stepInstalling(ctx context.Context, job *pkindexpb.PKUniqueJobMeta) (pkindexpb.PKJobState, bool, error) {
	if b.c.deps.ManifestInstaller == nil {
		return job.GetState(), false, merr.WrapErrServiceUnavailableMsg("manifest installer is not initialized")
	}
	for _, vc := range sortedKeys(job.GetVchannels()) {
		vcState := job.Vchannels[vc]
		if vcState.GetManifestInstalled() {
			continue
		}
		_, err := b.c.deps.ManifestInstaller.InstallBase(ctx, manifest.BaseManifestInstall{
			CollectionID:       job.GetCollectionId(),
			IndexID:            job.GetIndexId(),
			VChannel:           vc,
			CheckpointTimeTick: vcState.GetCutTimestamp(),
			SSTs:               vcState.GetRBaseOutputs(),
		})
		if err != nil {
			if errors.Is(err, manifest.ErrStaleEdit) ||
				errors.Is(err, manifest.ErrDuplicateSST) ||
				errors.Is(err, manifest.ErrSSTReclaimed) ||
				errors.Is(err, pkindex.ErrCorrupted) {
				return job.GetState(), false, merr.WrapErrDataIntegrity(err, "install base manifest for job %d on %s", job.GetJobId(), vc)
			}
			if errors.Is(err, pkindex.ErrUnavailable) {
				return job.GetState(), false, merr.WrapErrServiceUnavailableErr(err, "install base manifest for job %d on %s", job.GetJobId(), vc)
			}
			if isNonRetriableJobErr(err) {
				return job.GetState(), false, err
			}
			return job.GetState(), false, merr.WrapErrServiceUnavailableErr(err, "install base manifest for job %d on %s", job.GetJobId(), vc)
		}
		vcState.ManifestInstalled = true
		if err := b.c.meta.SaveJob(ctx, job); err != nil {
			return job.GetState(), false, err
		}
	}
	return pkindexpb.PKJobState_PK_JOB_STATE_PREWARMING, false, nil
}

func (b *backfillMode) stepPrewarming(ctx context.Context, job *pkindexpb.PKUniqueJobMeta) (pkindexpb.PKJobState, bool, error) {
	// Always drive StartBackfillPrewarm / QueryBackfillPrewarmState to
	// CAUGHT_UP on BOTH Primary and Secondary before completing. On a CDC
	// secondary where replicated ActivatePKIndex arrived early, SN deferred
	// promotion and waits for StartBackfillPrewarm to reach CAUGHT_UP before
	// maybePromoteDeferredSecondaryLocked promotes the index to ACTIVE.
	var prewarmClient BackfillPrewarmClient
	if b.c.deps.PrewarmClient != nil {
		prewarmClient = b.c.deps.PrewarmClient()
	}
	if prewarmClient == nil {
		return job.GetState(), false, merr.WrapErrServiceUnavailableMsg("streamingnode backfill prewarm client is not ready")
	}

	// Always probe every vchannel via idempotent StartBackfillPrewarm (O(1) on
	// an already-CAUGHT_UP shard) before advancing to ACTIVATING so that if an
	// earlier Prewarmed shard's StreamingNode restarted or moved PChannels
	// while another shard was still catching up, prewarm self-heals cleanly
	// instead of failing ActivatePKIndex with NOT_PREWARMED.
	allPrewarmed := true
	for _, vc := range sortedKeys(job.GetVchannels()) {
		vcState := job.Vchannels[vc]
		startResp, err := prewarmClient.StartBackfillPrewarm(ctx, &streamingpb.StartBackfillPrewarmRequest{
			Vchannel:     vc,
			CollectionId: job.GetCollectionId(),
			IndexId:      job.GetIndexId(),
			CutTimeTick:  vcState.GetCutTimestamp(),
		})
		if err != nil {
			return job.GetState(), false, merr.WrapErrServiceUnavailableErr(err, "start backfill prewarm on %s", vc)
		}
		switch startResp.GetState() {
		case streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_CAUGHT_UP:
			if !vcState.GetPrewarmed() {
				vcState.Prewarmed = true
				if err := b.c.meta.SaveJob(ctx, job); err != nil {
					return job.GetState(), false, err
				}
			}
			continue
		case streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_FAILED:
			return job.GetState(), false, classifyPrewarmFailure(vc, startResp.GetFailKind(), startResp.GetFailReason())
		}

		queryResp, err := prewarmClient.QueryBackfillPrewarmState(ctx, &streamingpb.QueryBackfillPrewarmStateRequest{
			Vchannel:     vc,
			CollectionId: job.GetCollectionId(),
			IndexId:      job.GetIndexId(),
		})
		if err != nil {
			return job.GetState(), false, merr.WrapErrServiceUnavailableErr(err, "query backfill prewarm state on %s", vc)
		}
		switch queryResp.GetState() {
		case streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_CAUGHT_UP:
			if !vcState.GetPrewarmed() {
				vcState.Prewarmed = true
				if err := b.c.meta.SaveJob(ctx, job); err != nil {
					return job.GetState(), false, err
				}
			}
		case streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_FAILED:
			return job.GetState(), false, classifyPrewarmFailure(vc, queryResp.GetFailKind(), queryResp.GetFailReason())
		default:
			if vcState.GetPrewarmed() {
				vcState.Prewarmed = false
				if err := b.c.meta.SaveJob(ctx, job); err != nil {
					return job.GetState(), false, err
				}
			}
			allPrewarmed = false
		}
	}

	if !allPrewarmed {
		return pkindexpb.PKJobState_PK_JOB_STATE_PREWARMING, false, nil
	}

	// Re-read job in case replicated ActivatePKIndexV2AckCallback marked all
	// vchannels activated while prewarm was catching up.
	latest := b.c.meta.GetJob(job.GetJobId())
	if latest != nil {
		job = latest
	}
	if b.allVChannelsActivated(job) {
		return pkindexpb.PKJobState_PK_JOB_STATE_COMPLETED, true, nil
	}

	role, err := b.replicationRole(ctx)
	if err != nil {
		return job.GetState(), false, merr.WrapErrServiceUnavailableErr(err, "resolve replication role after prewarm")
	}
	if role != replicateutil.RolePrimary {
		// Secondary waits for the replicated ActivatePKIndexV2AckCallback (or
		// replicated DropIndex on primary failure).
		return pkindexpb.PKJobState_PK_JOB_STATE_PREWARMING, false, nil
	}
	return pkindexpb.PKJobState_PK_JOB_STATE_ACTIVATING, false, nil
}

func classifyPrewarmFailure(vchannel string, kind streamingpb.BackfillPrewarmFailKind, reason string) error {
	switch kind {
	case streamingpb.BackfillPrewarmFailKind_BACKFILL_PREWARM_FAIL_KIND_DUPLICATE_PK:
		if reason == "" {
			reason = "duplicate primary key in backfill replay window"
		}
		return merr.WrapErrDuplicatePrimaryKeyMsg("vchannel %s: %s", vchannel, reason)
	case streamingpb.BackfillPrewarmFailKind_BACKFILL_PREWARM_FAIL_KIND_UNSUPPORTED_OP:
		if reason == "" {
			reason = "unsupported operation in backfill replay window"
		}
		return merr.WrapErrOperationNotSupportedMsg("vchannel %s: %s", vchannel, reason)
	case streamingpb.BackfillPrewarmFailKind_BACKFILL_PREWARM_FAIL_KIND_CORRUPTED:
		if reason == "" {
			reason = "corrupted data during backfill prewarm"
		}
		return merr.WrapErrDataIntegrityMsg("vchannel %s: %s", vchannel, reason)
	default:
		if reason == "" {
			reason = "transient backfill prewarm failure"
		}
		return merr.WrapErrServiceUnavailableMsg("vchannel %s: %s", vchannel, reason)
	}
}

func (b *backfillMode) stepActivating(ctx context.Context, job *pkindexpb.PKUniqueJobMeta) (pkindexpb.PKJobState, bool, error) {
	if b.allVChannelsActivated(job) {
		return pkindexpb.PKJobState_PK_JOB_STATE_COMPLETED, true, nil
	}
	role, err := b.replicationRole(ctx)
	if err != nil {
		return job.GetState(), false, merr.WrapErrServiceUnavailableErr(err, "resolve replication role before ActivatePKIndex")
	}
	if role != replicateutil.RolePrimary {
		return pkindexpb.PKJobState_PK_JOB_STATE_ACTIVATING, false, nil
	}
	if b.c.deps.Broadcaster == nil {
		return job.GetState(), false, merr.WrapErrServiceUnavailableMsg("backfill broadcaster is not initialized")
	}
	if err := b.c.deps.Broadcaster.BroadcastActivatePKIndex(ctx, job.GetCollectionId(), job.GetFieldId(), job.GetIndexId(), job.GetJobId()); err != nil {
		return job.GetState(), false, err
	}

	// Re-read the outcome persisted by ActivatePKIndexV2AckCallback.
	updated := b.c.meta.GetJob(job.GetJobId())
	if updated == nil {
		return job.GetState(), false, merr.WrapErrServiceNotReadyMsg("pk unique job %d disappeared after ActivatePKIndex", job.GetJobId())
	}
	if updated.GetState() == pkindexpb.PKJobState_PK_JOB_STATE_FAILED {
		return pkindexpb.PKJobState_PK_JOB_STATE_FAILED, false, nil
	}
	if updated.GetFailCode() != 0 {
		return job.GetState(), false, errorFromFailCode(updated.GetFailCode(), updated.GetFailReason())
	}
	if b.allVChannelsActivated(updated) {
		return pkindexpb.PKJobState_PK_JOB_STATE_COMPLETED, true, nil
	}
	return pkindexpb.PKJobState_PK_JOB_STATE_ACTIVATING, false, merr.WrapErrServiceNotReadyMsg("ActivatePKIndex ack not yet reflected on job %d", job.GetJobId())
}

// CleanupOnFail aborts scheduled tasks, removes staging objects (best-effort),
// marks an still-InProgress index Failed and triggers dropFailedPKIndex
// compensation on Primary, and releases all DataView refs & RAM split plans.
func (b *backfillMode) CleanupOnFail(ctx context.Context, job *pkindexpb.PKUniqueJobMeta, tasks []*pkindexpb.PKTaskMeta) error {
	if b.c.scheduler != nil {
		for _, t := range tasks {
			if t.GetAttemptTaskId() > 0 {
				b.c.scheduler.AbortAndRemoveTask(t.GetAttemptTaskId())
			}
		}
	}

	if b.c.deps.StagingCleaner != nil {
		prefix := pkindex.StagingJobDir(b.c.deps.RootPath, job.GetCollectionId(), job.GetJobId())
		if err := b.c.deps.StagingCleaner.RemoveWithPrefix(ctx, prefix); err != nil {
			mlog.Warn(ctx, "best-effort cleanup of backfill staging dir failed; staging GC will reclaim",
				mlog.FieldCollectionID(job.GetCollectionId()),
				mlog.FieldJobID(job.GetJobId()),
				mlog.String("prefix", prefix),
				mlog.Err(err))
		}
	}

	var cleanupErr error
	// Only compensate index failure on Primary while the collection and index
	// are still alive. If ActivatePKIndexV2AckCallback already transitioned the
	// index to Failed, MarkIndexFailed is a no-op and NotifyPKIndexFail still
	// wakes IndexInspector cleanly. Any transient failure here is returned and
	// retried on subsequent reconcile ticks while isIndexLive remains true.
	if b.c.isCollectionCreated(job.GetCollectionId()) && b.c.isIndexLive(job.GetCollectionId(), job.GetIndexId()) {
		role, err := b.replicationRole(ctx)
		if err != nil {
			mlog.Warn(ctx, "deferring index failure compensation because replication role is unknown",
				mlog.FieldCollectionID(job.GetCollectionId()),
				mlog.FieldIndexID(job.GetIndexId()),
				mlog.FieldJobID(job.GetJobId()),
				mlog.Err(err))
			cleanupErr = err
		} else if role == replicateutil.RolePrimary {
			markFailedOK := true
			if b.c.deps.MarkIndexFailed != nil {
				if err := b.c.deps.MarkIndexFailed(ctx, job.GetCollectionId(), job.GetIndexId(), job.GetFailReason()); err != nil {
					mlog.Warn(ctx, "failed to mark backfilling index Failed before compensation; will retry",
						mlog.FieldCollectionID(job.GetCollectionId()),
						mlog.FieldIndexID(job.GetIndexId()),
						mlog.FieldJobID(job.GetJobId()),
						mlog.Err(err))
					cleanupErr = err
					markFailedOK = false
				}
			}
			if markFailedOK && b.c.deps.NotifyPKIndexFail != nil {
				b.c.deps.NotifyPKIndexFail(ctx, job.GetCollectionId(), job.GetIndexId())
			}
		}
	}

	b.c.releaseDataViewRefs(job.GetJobId())
	b.c.deleteSplitPlan(job.GetJobId())
	b.c.clearTaskRetries(job.GetJobId())
	return cleanupErr
}

func errorFromFailCode(code int32, reason string) error {
	if reason == "" {
		reason = "primary key unique job failed"
	}
	switch code {
	case merr.Code(merr.ErrDuplicatePrimaryKey):
		return merr.WrapErrDuplicatePrimaryKeyMsg("%s", reason)
	case merr.Code(merr.ErrOperationNotSupported):
		return merr.WrapErrOperationNotSupportedMsg("%s", reason)
	case merr.Code(merr.ErrDataIntegrity):
		return merr.WrapErrDataIntegrityMsg("%s", reason)
	case merr.Code(merr.ErrServiceUnimplemented):
		return merr.Wrapf(merr.ErrServiceUnimplemented, "%s", reason)
	case merr.Code(merr.ErrParameterInvalid):
		return merr.WrapErrParameterInvalidMsg("%s", reason)
	case merr.Code(merr.ErrServiceNotReady):
		return merr.WrapErrServiceNotReadyMsg("%s", reason)
	case merr.Code(merr.ErrServiceUnavailable):
		return merr.WrapErrServiceUnavailableMsg("%s", reason)
	default:
		return merr.WrapErrServiceInternalMsg("%s", reason)
	}
}
