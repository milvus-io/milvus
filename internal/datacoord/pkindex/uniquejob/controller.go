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
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"golang.org/x/time/rate"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/pkindex/manifest"
	"github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const maxConcurrentReconciles = 8

type taskRetryKey struct {
	jobID     int64
	logicalID string
}

type logicalBackoff struct {
	attempts  int
	notBefore time.Time
}

// Controller is the single level-triggered K8s-style reconciler for all
// PKUniqueJob instances (Backfill in PR 2, Dedup in PR 3).
//
// Lock ordering invariant: qMu, dvRefMu, splitMu, and retryMu are strict leaf
// locks — never nested and never held across etcd, RPC, scheduler, or DataView
// manager I/O.
type Controller struct {
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	meta      Meta
	scheduler task.GlobalScheduler
	deps      Deps
	modes     map[pkindexpb.PKJobMode]ModeStrategy
	now       func() time.Time

	dvRefMu sync.Mutex
	dvRefs  map[int64]map[string]dataview.DataViewRef // jobID -> vchannel -> pinned DataViewRef

	splitMu    sync.RWMutex
	splitCache map[int64]map[string]*SplitPlan // RAM-only split plans; never persisted to etcd

	retryMu               sync.Mutex
	missingPayloadRetries map[taskRetryKey]int
	retryBackoffs         map[taskRetryKey]logicalBackoff
	mustRotate            map[taskRetryKey]struct{}

	qMu      sync.Mutex
	dirty    map[int64]struct{}
	inFlight map[int64]struct{}
	wakeCh   chan struct{}
	sem      chan struct{}
}

// NewController constructs a PKUniqueJob Controller with Backfill mode
// registered. Call Reload before Start, and before DataCoord GC starts.
func NewController(ctx context.Context, jobMeta Meta, scheduler task.GlobalScheduler, deps Deps) *Controller {
	cctx, cancel := context.WithCancel(ctx) //nolint:gosec // G118: cancel is invoked by Close.
	c := &Controller{
		ctx:                   cctx,
		cancel:                cancel,
		meta:                  jobMeta,
		scheduler:             scheduler,
		deps:                  deps,
		modes:                 make(map[pkindexpb.PKJobMode]ModeStrategy),
		now:                   time.Now,
		dvRefs:                make(map[int64]map[string]dataview.DataViewRef),
		splitCache:            make(map[int64]map[string]*SplitPlan),
		missingPayloadRetries: make(map[taskRetryKey]int),
		retryBackoffs:         make(map[taskRetryKey]logicalBackoff),
		mustRotate:            make(map[taskRetryKey]struct{}),
		dirty:                 make(map[int64]struct{}),
		inFlight:              make(map[int64]struct{}),
		wakeCh:                make(chan struct{}, 1),
		sem:                   make(chan struct{}, maxConcurrentReconciles),
	}
	c.modes[pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL] = newBackfillMode(c)
	return c
}

// RegisterMode registers a ModeStrategy (extension point for PR 3 Dedup).
func (c *Controller) RegisterMode(mode pkindexpb.PKJobMode, strategy ModeStrategy) {
	c.modes[mode] = strategy
}

// Meta returns the job/task metadata catalog.
func (c *Controller) Meta() Meta { return c.meta }

func (c *Controller) config() Config {
	if c.deps.Config != nil {
		return c.deps.Config().withDefaults()
	}
	return ConfigFromParams()
}

func (c *Controller) isCollectionCreated(collectionID int64) bool {
	if c.deps.IsCollectionCreated != nil {
		return c.deps.IsCollectionCreated(collectionID)
	}
	if c.deps.GetCollection != nil {
		return c.deps.GetCollection(collectionID) != nil
	}
	return true
}

func (c *Controller) getCollection(collectionID int64) *meta.CollectionInfo {
	if c.deps.GetCollection == nil {
		return nil
	}
	return c.deps.GetCollection(collectionID)
}

func (c *Controller) getSegment(ctx context.Context, segmentID int64) *meta.SegmentInfo {
	if c.deps.GetSegment == nil {
		return nil
	}
	return c.deps.GetSegment(ctx, segmentID)
}

func (c *Controller) isIndexLive(collectionID, indexID int64) bool {
	if c.deps.IsIndexLive == nil {
		return true
	}
	return c.deps.IsIndexLive(collectionID, indexID)
}

// Reload loads persisted jobs & tasks from etcd, immediately re-acquires
// per-vchannel DataViewRefs for all non-terminal jobs BEFORE GC can run, and
// re-enqueues in-flight worker tasks into GlobalScheduler.
func (c *Controller) Reload(ctx context.Context) error {
	if err := c.meta.Reload(ctx); err != nil {
		return err
	}
	for _, job := range c.meta.ListJobs() {
		if IsTerminalJobState(job.GetState()) {
			if c.needsTerminalReconcile(job) {
				c.Notify(job.GetJobId())
			}
			continue
		}
		if !c.isCollectionCreated(job.GetCollectionId()) {
			c.Notify(job.GetJobId())
			continue
		}

		// Re-acquire every pinned vchannel_source_data_version before GC starts.
		if c.deps.DataViewManager != nil {
			for _, vc := range sortedKeys(job.GetVchannels()) {
				vcState := job.Vchannels[vc]
				ver := vcState.GetVchannelSourceDataVersion()
				if ver == nil {
					continue
				}
				ref, err := c.deps.DataViewManager.Get(ctx, job.GetCollectionId(), ver)
				if err != nil {
					if errors.Is(err, merr.ErrCollectionNotFound) || !c.isCollectionCreated(job.GetCollectionId()) {
						mlog.Warn(ctx, "collection gone during pk unique job reload; will fail and clean up job",
							mlog.FieldCollectionID(job.GetCollectionId()),
							mlog.FieldJobID(job.GetJobId()),
							mlog.FieldVChannel(vc),
							mlog.Err(err))
						break
					}
					return merr.Wrapf(err, "re-acquire pinned DataView ref for pk unique job %d vchannel %s", job.GetJobId(), vc)
				}
				if ref == nil {
					return merr.WrapErrDataIntegrityMsg("pinned DataView ref missing for pk unique job %d vchannel %s", job.GetJobId(), vc)
				}
				c.putDataViewRef(job.GetJobId(), vc, ref)
			}
		}

		// Re-register in-flight tasks with GlobalScheduler so already-running
		// worker attempts continue polling cleanly after restart.
		if c.scheduler != nil {
			for _, t := range c.meta.ListTasks(job.GetJobId(), "") {
				if t.GetState() == pkindexpb.PKTaskState_PK_TASK_STATE_IN_PROGRESS {
					c.enqueueTaskRunner(job, t)
				}
			}
		}
		c.Notify(job.GetJobId())
	}
	return nil
}

// Start launches the level-triggered reconcile loop with a 2s fallback tick.
func (c *Controller) Start() {
	c.wg.Add(1)
	go c.loop()
}

// Close stops the reconcile loop, waits for in-flight reconciles, and releases
// all held DataViewRefs.
func (c *Controller) Close() {
	c.cancel()
	c.wg.Wait()
	c.releaseAllDataViewRefs()
}

// Notify marks jobID dirty and wakes the reconciler non-blockingly.
func (c *Controller) Notify(jobID int64) {
	if jobID <= 0 {
		return
	}
	c.qMu.Lock()
	c.dirty[jobID] = struct{}{}
	c.qMu.Unlock()
	select {
	case c.wakeCh <- struct{}{}:
	default:
	}
}

func (c *Controller) loop() {
	defer c.wg.Done()
	ticker := time.NewTicker(c.config().ReconcileInterval)
	defer ticker.Stop()

	for {
		c.drainDirty()
		select {
		case <-c.ctx.Done():
			return
		case <-c.wakeCh:
		case <-ticker.C:
			for _, job := range c.meta.ListJobs() {
				if !IsTerminalJobState(job.GetState()) || c.needsTerminalReconcile(job) {
					c.qMu.Lock()
					c.dirty[job.GetJobId()] = struct{}{}
					c.qMu.Unlock()
				}
			}
		}
	}
}

func (c *Controller) drainDirty() {
	var toRun []int64
	c.qMu.Lock()
	for jobID := range c.dirty {
		if _, running := c.inFlight[jobID]; running {
			continue
		}
		delete(c.dirty, jobID)
		c.inFlight[jobID] = struct{}{}
		toRun = append(toRun, jobID)
	}
	c.qMu.Unlock()

	slices.Sort(toRun)
	for _, jobID := range toRun {
		select {
		case c.sem <- struct{}{}:
		case <-c.ctx.Done():
			c.qMu.Lock()
			delete(c.inFlight, jobID)
			c.qMu.Unlock()
			return
		}
		c.wg.Add(1)
		go func(id int64) {
			defer c.wg.Done()
			defer func() { <-c.sem }()
			defer func() {
				c.qMu.Lock()
				delete(c.inFlight, id)
				_, stillDirty := c.dirty[id]
				c.qMu.Unlock()
				if stillDirty {
					select {
					case c.wakeCh <- struct{}{}:
					default:
					}
				}
			}()
			c.ReconcileOnce(c.ctx, id)
		}(jobID)
	}
}

// CreateBackfillJob idempotently creates the PENDING Backfill PKUniqueJob for
// idx (using jobID = indexID for deterministic Primary/Secondary symmetry) and
// wakes the reconciler.
func (c *Controller) CreateBackfillJob(ctx context.Context, collectionID, fieldID, indexID int64, indexName string) error {
	if collectionID <= 0 || indexID <= 0 {
		return merr.WrapErrServiceInternalMsg("CreateBackfillJob requires positive collectionID (%d) and indexID (%d)", collectionID, indexID)
	}
	var timeoutTs int64
	if timeout := c.config().JobTimeout; timeout > 0 {
		timeoutTs = c.now().Add(timeout).UnixMilli()
	}
	vchannels := make(map[string]*pkindexpb.VChannelJobState)
	if coll := c.getCollection(collectionID); coll != nil {
		for _, vc := range coll.VChannelNames {
			vchannels[vc] = &pkindexpb.VChannelJobState{Vchannel: vc}
		}
	}
	job := &pkindexpb.PKUniqueJobMeta{
		JobId:        indexID,
		Mode:         pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL,
		State:        pkindexpb.PKJobState_PK_JOB_STATE_PENDING,
		CollectionId: collectionID,
		IndexId:      indexID,
		IndexName:    indexName,
		FieldId:      fieldID,
		CreateTs:     c.now().UnixMilli(),
		UpdateTs:     c.now().UnixMilli(),
		TimeoutTs:    timeoutTs,
		Vchannels:    vchannels,
	}
	if err := c.meta.CreateJob(ctx, job); err != nil {
		return err
	}
	if indexName != "" {
		if err := c.meta.ClearFailedBackfill(ctx, collectionID, indexName); err != nil {
			mlog.Warn(ctx, "best-effort cleanup of prior failed backfill metadata failed",
				mlog.FieldCollectionID(collectionID),
				mlog.FieldJobID(indexID),
				mlog.String("indexName", indexName),
				mlog.Err(err))
		}
	}
	c.Notify(indexID)
	return nil
}

// OnPrepareBackfillAck is invoked by PreparePKIndexBackfillV2AckCallback on
// both Primary and Secondary. It pins each vchannel's AckDataVersion into
// dvRefs BEFORE persisting and returning so the broadcaster can release its
// own AckBarrier refs with zero refcount gap.
func (c *Controller) OnPrepareBackfillAck(
	ctx context.Context,
	collectionID, fieldID, indexID, jobID int64,
	acks []VChannelPrepareAck,
	failCode int32,
	failReason string,
) error {
	if !c.isCollectionCreated(collectionID) {
		return nil
	}
	job := c.meta.GetJob(jobID)
	if job == nil {
		if !c.isIndexLive(collectionID, indexID) {
			return nil
		}
		// Defensive creation if callback arrives before CreateBackfillJob on a
		// recovery path (idempotent).
		if err := c.CreateBackfillJob(ctx, collectionID, fieldID, indexID, ""); err != nil {
			return err
		}
		job = c.meta.GetJob(jobID)
		if job == nil {
			return merr.WrapErrServiceNotReadyMsg("pk unique job %d not visible after create", jobID)
		}
	}
	if IsTerminalJobState(job.GetState()) {
		return nil
	}

	if failCode != 0 || failReason != "" {
		job.FailCode = failCode
		if job.FailCode == 0 {
			job.FailCode = merr.Code(merr.ErrServiceInternal)
		}
		job.FailReason = failReason
		job.State = pkindexpb.PKJobState_PK_JOB_STATE_FAILED
		if err := c.meta.SaveJob(ctx, job); err != nil {
			return err
		}
		c.Notify(jobID)
		return nil
	}

	// Acquire every per-vchannel DataViewRef before mutating state or returning.
	acquired := make(map[string]dataview.DataViewRef, len(acks))
	releaseAcquired := func() {
		for _, ref := range acquired {
			if ref != nil {
				ref.Deref()
			}
		}
	}
	if c.deps.DataViewManager != nil {
		for _, ack := range acks {
			if ack.AckDataVersion == nil {
				releaseAcquired()
				return merr.WrapErrDataIntegrityMsg("missing AckDataVersion in PreparePKIndexBackfill ack for shard %s", ack.VChannel)
			}
			ref, err := c.deps.DataViewManager.Get(ctx, collectionID, ack.AckDataVersion)
			if err != nil {
				releaseAcquired()
				return merr.Wrapf(err, "pin DataView %v for pk unique job %d shard %s", ack.AckDataVersion, jobID, ack.VChannel)
			}
			if ref == nil {
				releaseAcquired()
				return merr.WrapErrDataIntegrityMsg("missing DataView %v for pk unique job %d shard %s", ack.AckDataVersion, jobID, ack.VChannel)
			}
			acquired[ack.VChannel] = ref
		}
	}

	if job.Vchannels == nil {
		job.Vchannels = make(map[string]*pkindexpb.VChannelJobState, len(acks))
	}
	var summaryVer *viewpb.DataVersion
	for _, ack := range acks {
		vcState := job.Vchannels[ack.VChannel]
		if vcState == nil {
			vcState = &pkindexpb.VChannelJobState{Vchannel: ack.VChannel}
			job.Vchannels[ack.VChannel] = vcState
		}
		vcState.CutTimestamp = ack.CutTimestamp
		vcState.CutMessageId = slices.Clone(ack.CutMessageID)
		vcState.VchannelSourceDataVersion = proto.CloneOf(ack.AckDataVersion)
		if summaryVer == nil || compareDataVersion(ack.AckDataVersion, summaryVer) > 0 {
			summaryVer = proto.CloneOf(ack.AckDataVersion)
		}
	}
	job.SourceDataVersion = summaryVer

	if err := c.meta.SaveJob(ctx, job); err != nil {
		releaseAcquired()
		return err
	}
	for vc, ref := range acquired {
		c.putDataViewRef(jobID, vc, ref)
	}
	c.Notify(jobID)
	return nil
}

// OnActivateBackfillAck is invoked by ActivatePKIndexV2AckCallback on both
// Primary and Secondary after it has exclusively updated model.Index.State.
func (c *Controller) OnActivateBackfillAck(
	ctx context.Context,
	collectionID, indexID, jobID int64,
	state commonpb.IndexState,
	failCode int32,
	failReason string,
	activatedVChannels []string,
) error {
	job := c.meta.GetJob(jobID)
	if job == nil || IsTerminalJobState(job.GetState()) {
		return nil
	}
	if state == commonpb.IndexState_Failed {
		// ActivatePKIndexV2AckCallback has already transitioned model.Index to
		// Failed (and SN cleared PkIndex on Primary), so activation is
		// terminally failed and must never re-broadcast ActivatePKIndex.
		job.State = pkindexpb.PKJobState_PK_JOB_STATE_FAILED
		job.FailCode = failCode
		if job.FailCode == 0 {
			job.FailCode = merr.Code(merr.ErrServiceInternal)
		}
		job.FailReason = failReason
		if err := c.meta.SaveJob(ctx, job); err != nil {
			return err
		}
		c.Notify(jobID)
		return nil
	}
	if job.Vchannels == nil {
		job.Vchannels = make(map[string]*pkindexpb.VChannelJobState, len(activatedVChannels))
	}
	for _, vc := range activatedVChannels {
		vcState := job.Vchannels[vc]
		if vcState == nil {
			vcState = &pkindexpb.VChannelJobState{Vchannel: vc}
			job.Vchannels[vc] = vcState
		}
		vcState.Activated = true
	}
	if err := c.meta.SaveJob(ctx, job); err != nil {
		return err
	}
	c.Notify(jobID)
	return nil
}

// OnCollectionDropping preempts any active jobs on collectionID and clears
// cached failed backfill records asynchronously via the reconciler.
func (c *Controller) OnCollectionDropping(collectionID int64) {
	for _, job := range c.meta.ListJobs() {
		if job.GetCollectionId() == collectionID {
			c.Notify(job.GetJobId())
		}
	}
}

// OnIndexDropped wakes any active backfill jobs targeting indexIDs (or all
// indexes of collectionID when indexIDs is empty) so they abort and release
// resources immediately.
func (c *Controller) OnIndexDropped(collectionID int64, indexIDs []int64) {
	for _, job := range c.meta.ListJobs() {
		if job.GetCollectionId() != collectionID || job.GetMode() != pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL {
			continue
		}
		if IsTerminalJobState(job.GetState()) {
			continue
		}
		if len(indexIDs) == 0 || slices.Contains(indexIDs, job.GetIndexId()) {
			c.Notify(job.GetJobId())
		}
	}
}

// ReconcileOnce executes one level-triggered reconciliation pass for jobID.
// Exported for deterministic unit testing.
func (c *Controller) ReconcileOnce(ctx context.Context, jobID int64) {
	job := c.meta.GetJob(jobID)
	if job == nil {
		return
	}

	// If the collection is dropped, clean up terminal job/task metadata so
	// dropped collections never leak etcd keys or stale failures into DescribeIndex.
	if !c.isCollectionCreated(job.GetCollectionId()) {
		if IsTerminalJobState(job.GetState()) {
			_ = c.meta.DeleteJobAndTasks(ctx, jobID)
			c.releaseDataViewRefs(jobID)
			c.deleteSplitPlan(jobID)
			c.clearTaskRetries(jobID)
			return
		}
		c.failJob(ctx, job, merr.Code(merr.ErrCollectionNotFound), "collection dropped")
		_ = c.meta.DeleteJobAndTasks(ctx, jobID)
		return
	}

	if IsTerminalJobState(job.GetState()) {
		// Ensure cleanup ran if a callback marked FAILED directly (e.g.
		// PreparePKIndexBackfillV2AckCallback).
		if job.GetState() == pkindexpb.PKJobState_PK_JOB_STATE_FAILED {
			if strategy := c.modes[job.GetMode()]; strategy != nil {
				_ = strategy.CleanupOnFail(ctx, job, c.meta.ListTasks(jobID, ""))
			}
		} else {
			c.releaseDataViewRefs(jobID)
			c.deleteSplitPlan(jobID)
			c.clearTaskRetries(jobID)
		}
		return
	}

	// Backfill preemption when the index is deleted mid-flight (e.g. user
	// DropIndex or replicated dropFailedPKIndex on Secondary).
	if job.GetMode() == pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL && !c.isIndexLive(job.GetCollectionId(), job.GetIndexId()) {
		c.failJob(ctx, job, merr.Code(merr.ErrIndexNotFound), "index dropped")
		return
	}

	// Check hard timeout.
	if job.GetTimeoutTs() > 0 && c.now().UnixMilli() > job.GetTimeoutTs() {
		c.failJob(ctx, job, merr.Code(merr.ErrServiceUnavailable), "pk unique job timed out")
		return
	}

	strategy := c.modes[job.GetMode()]
	if strategy == nil {
		c.failJob(ctx, job, merr.Code(merr.ErrServiceUnimplemented), "unsupported pk unique job mode "+job.GetMode().String())
		return
	}

	switch job.GetState() {
	case pkindexpb.PKJobState_PK_JOB_STATE_PENDING:
		c.reconcilePending(ctx, job)
	case pkindexpb.PKJobState_PK_JOB_STATE_PREPARING:
		c.reconcilePreparing(ctx, job, strategy)
	case pkindexpb.PKJobState_PK_JOB_STATE_SCANNING:
		c.reconcileScanning(ctx, job, strategy)
	case pkindexpb.PKJobState_PK_JOB_STATE_PLANNING_SPLIT:
		c.reconcilePlanningSplit(ctx, job)
	case pkindexpb.PKJobState_PK_JOB_STATE_MERGING:
		c.reconcileMerging(ctx, job, strategy)
	case pkindexpb.PKJobState_PK_JOB_STATE_INSTALLING,
		pkindexpb.PKJobState_PK_JOB_STATE_PREWARMING,
		pkindexpb.PKJobState_PK_JOB_STATE_ACTIVATING:
		c.reconcilePostMerge(ctx, job, strategy)
	default:
		c.failJob(ctx, job, merr.Code(merr.ErrServiceInternal), "unknown pk unique job state "+job.GetState().String())
	}
}

func (c *Controller) reconcilePending(ctx context.Context, job *pkindexpb.PKUniqueJobMeta) {
	if c.deps.CheckPendingPreconditions != nil {
		if err := c.deps.CheckPendingPreconditions(ctx, job.GetCollectionId()); err != nil {
			if isNonRetriableJobErr(err) {
				c.failJob(ctx, job, merr.Code(err), err.Error())
				return
			}
			mlog.RatedWarn(ctx, rate.Limit(1), "pk unique job pending preconditions not ready yet",
				mlog.FieldCollectionID(job.GetCollectionId()),
				mlog.FieldJobID(job.GetJobId()),
				mlog.Err(err))
			return
		}
	}

	if c.deps.CompactionDrainer != nil {
		drained, err := c.deps.CompactionDrainer.AbortCollectionCompactions(ctx, job.GetCollectionId())
		if err != nil {
			mlog.RatedWarn(ctx, rate.Limit(1), "pk unique job failed to abort collection compactions; will retry",
				mlog.FieldCollectionID(job.GetCollectionId()),
				mlog.FieldJobID(job.GetJobId()),
				mlog.Err(err))
			return
		}
		if !drained {
			mlog.RatedInfo(ctx, rate.Limit(1), "pk unique job waiting for in-flight compactions to drain",
				mlog.FieldCollectionID(job.GetCollectionId()),
				mlog.FieldJobID(job.GetJobId()))
			return
		}
	}

	// Ensure vchannels map is populated from collection metadata.
	if len(job.GetVchannels()) == 0 {
		coll := c.getCollection(job.GetCollectionId())
		if coll == nil || len(coll.VChannelNames) == 0 {
			mlog.RatedWarn(ctx, rate.Limit(1), "pk unique job waiting for collection vchannels",
				mlog.FieldCollectionID(job.GetCollectionId()),
				mlog.FieldJobID(job.GetJobId()))
			return
		}
		job.Vchannels = make(map[string]*pkindexpb.VChannelJobState, len(coll.VChannelNames))
		for _, vc := range coll.VChannelNames {
			job.Vchannels[vc] = &pkindexpb.VChannelJobState{Vchannel: vc}
		}
	}

	job.State = pkindexpb.PKJobState_PK_JOB_STATE_PREPARING
	if err := c.meta.SaveJob(ctx, job); err != nil {
		mlog.Warn(ctx, "failed to advance pk unique job to PREPARING",
			mlog.FieldJobID(job.GetJobId()), mlog.Err(err))
		return
	}
	c.Notify(job.GetJobId())
}

func (c *Controller) reconcilePreparing(ctx context.Context, job *pkindexpb.PKUniqueJobMeta, strategy ModeStrategy) {
	if err := strategy.PrepareBroadcast(ctx, job); err != nil {
		if isNonRetriableJobErr(err) {
			c.failJob(ctx, job, merr.Code(err), err.Error())
			return
		}
		mlog.RatedWarn(ctx, rate.Limit(1), "pk unique job PrepareBroadcast not ready; will retry",
			mlog.FieldCollectionID(job.GetCollectionId()),
			mlog.FieldJobID(job.GetJobId()),
			mlog.Err(err))
		return
	}

	// Re-read the job updated by PreparePKIndexBackfillV2AckCallback.
	job = c.meta.GetJob(job.GetJobId())
	if job == nil {
		return
	}
	if IsTerminalJobState(job.GetState()) {
		if job.GetState() == pkindexpb.PKJobState_PK_JOB_STATE_FAILED {
			_ = strategy.CleanupOnFail(ctx, job, c.meta.ListTasks(job.GetJobId(), ""))
		}
		return
	}

	coll := c.getCollection(job.GetCollectionId())
	if coll == nil {
		c.failJob(ctx, job, merr.Code(merr.ErrCollectionNotFound), "collection missing during PREPARING")
		return
	}

	// Collect StorageV3 L1/L2 segments and L0 delete segments per vchannel from
	// each shard's AckBarrier-pinned DataViewRef (never RecomputeNowWithRef!).
	type vcInputs struct {
		segments []*meta.SegmentInfo
		l0IDs    []int64
	}
	perVC := make(map[string]vcInputs, len(job.GetVchannels()))
	totalSegments := 0

	for _, vc := range sortedKeys(job.GetVchannels()) {
		vcState := job.Vchannels[vc]
		ref, err := c.getOrAcquireDataViewRef(ctx, job.GetJobId(), job.GetCollectionId(), vc, vcState.GetVchannelSourceDataVersion())
		if err != nil {
			if isNonRetriableJobErr(err) {
				c.failJob(ctx, job, merr.Code(err), err.Error())
				return
			}
			mlog.RatedWarn(ctx, rate.Limit(1), "pk unique job failed to acquire pinned DataViewRef; will retry",
				mlog.FieldJobID(job.GetJobId()), mlog.FieldVChannel(vc), mlog.Err(err))
			return
		}

		segs, coveredTs, err := c.extractVChannelSegments(ctx, job.GetCollectionId(), vc, ref, coll)
		if err != nil {
			if isNonRetriableJobErr(err) {
				c.failJob(ctx, job, merr.Code(err), err.Error())
				return
			}
			mlog.RatedWarn(ctx, rate.Limit(1), "pk unique job failed to extract vchannel segments; will retry",
				mlog.FieldJobID(job.GetJobId()), mlog.FieldVChannel(vc), mlog.Err(err))
			return
		}

		l0IDs := c.extractVChannelL0SegmentIDs(ctx, job.GetCollectionId(), vc, vcState.GetCutTimestamp(), coveredTs, coll)
		perVC[vc] = vcInputs{segments: segs, l0IDs: l0IDs}
		totalSegments += len(segs)
	}

	// 0-segment fast path: skip SCANNING / PLANNING_SPLIT / MERGING completely.
	if totalSegments == 0 {
		nextState, err := strategy.OnZeroSegments(ctx, job)
		if err != nil {
			if isNonRetriableJobErr(err) {
				c.failJob(ctx, job, merr.Code(err), err.Error())
			}
			return
		}
		job.State = nextState
		if err := c.meta.SaveJob(ctx, job); err != nil {
			mlog.Warn(ctx, "failed to persist 0-segment fast path transition", mlog.FieldJobID(job.GetJobId()), mlog.Err(err))
			return
		}
		c.Notify(job.GetJobId())
		return
	}

	// Reuse already-created ScanSort tasks if DataCoord crashed between
	// SaveTasks and SaveJob(SCANNING).
	existingTasks := c.meta.ListTasks(job.GetJobId(), "")
	existingByLogical := make(map[string]*pkindexpb.PKTaskMeta, len(existingTasks))
	for _, t := range existingTasks {
		existingByLogical[t.GetLogicalId()] = t
	}

	cfg := c.config()
	modeDir := stagingModeDir(job.GetMode())
	var newTasks []*pkindexpb.PKTaskMeta

	for _, vc := range sortedKeys(job.GetVchannels()) {
		vcState := job.Vchannels[vc]
		vcState.StagingSstBasePath = pkindex.StagingSSTBasePath(c.deps.RootPath, job.GetCollectionId(), job.GetJobId(), vc, modeDir)
		vcState.L0SegmentIds = perVC[vc].l0IDs

		segs := perVC[vc].segments
		if len(segs) == 0 {
			continue
		}
		batches := partitionSegmentsIntoBatches(segs, cfg.ScanBatchSegments, cfg.MaxScanBatches)
		for idx, batch := range batches {
			logicalID := ScanLogicalID(vc, int32(idx))
			if _, exists := existingByLogical[logicalID]; exists {
				continue
			}
			attemptID, err := c.deps.Allocator.AllocID(ctx)
			if err != nil {
				mlog.Warn(ctx, "failed to allocate attempt_task_id for ScanSort", mlog.FieldJobID(job.GetJobId()), mlog.Err(err))
				return
			}
			outputSSTID, err := c.deps.Allocator.AllocID(ctx)
			if err != nil {
				mlog.Warn(ctx, "failed to allocate output_sst_id for ScanSort", mlog.FieldJobID(job.GetJobId()), mlog.Err(err))
				return
			}
			segIDs := make([]int64, 0, len(batch))
			for _, seg := range batch {
				segIDs = append(segIDs, seg.GetID())
			}
			newTasks = append(newTasks, &pkindexpb.PKTaskMeta{
				LogicalId:     logicalID,
				JobId:         job.GetJobId(),
				Vchannel:      vc,
				Kind:          pkindexpb.PKTaskKind_PK_TASK_KIND_SCAN_SORT,
				AttemptTaskId: attemptID,
				RunId:         1,
				State:         pkindexpb.PKTaskState_PK_TASK_STATE_INIT,
				TaskSlot:      cfg.ScanSortSlotUsage,
				Detail: &pkindexpb.PKTaskMeta_ScanSort{
					ScanSort: &pkindexpb.ScanSortTaskMeta{
						BatchIndex:  int32(idx),
						SegmentIds:  segIDs,
						OutputSstId: outputSSTID,
					},
				},
			})
		}
	}

	if len(newTasks) > 0 {
		if err := c.meta.SaveTasks(ctx, newTasks...); err != nil {
			mlog.Warn(ctx, "failed to save ScanSort tasks", mlog.FieldJobID(job.GetJobId()), mlog.Err(err))
			return
		}
	}

	job.State = pkindexpb.PKJobState_PK_JOB_STATE_SCANNING
	if err := c.meta.SaveJob(ctx, job); err != nil {
		mlog.Warn(ctx, "failed to advance pk unique job to SCANNING", mlog.FieldJobID(job.GetJobId()), mlog.Err(err))
		return
	}
	for _, t := range c.meta.ListTasks(job.GetJobId(), "") {
		if t.GetKind() == pkindexpb.PKTaskKind_PK_TASK_KIND_SCAN_SORT &&
			t.GetState() == pkindexpb.PKTaskState_PK_TASK_STATE_INIT {
			c.maybeEnqueueTask(ctx, job, t)
		}
	}
	c.Notify(job.GetJobId())
}

func (c *Controller) extractVChannelSegments(
	ctx context.Context,
	collectionID int64,
	vchannel string,
	ref dataview.DataViewRef,
	coll *meta.CollectionInfo,
) ([]*meta.SegmentInfo, uint64, error) {
	if ref == nil || ref.DataView() == nil {
		return nil, 0, nil
	}
	var (
		segs      []*meta.SegmentInfo
		coveredTs uint64
		seen      = make(map[int64]struct{})
	)
	truncated := coll.LastTruncateTimeTicks[vchannel]
	for _, shard := range ref.DataView().GetShards() {
		if shard.GetVchannel() != vchannel {
			continue
		}
		coveredTs = min(shard.GetGrowingTransformStartAfterTimetick(), shard.GetCompactedTransformStartAfterTimetick())
		for _, part := range shard.GetPartitions() {
			if slices.Contains(coll.DroppingPartitions, part.GetPartitionId()) {
				continue
			}
			for _, segID := range part.GetSegmentIds() {
				if _, dup := seen[segID]; dup {
					continue
				}
				seen[segID] = struct{}{}
				seg := c.getSegment(ctx, segID)
				if seg == nil {
					return nil, 0, merr.WrapErrDataIntegrityMsg("pinned segment %d missing in meta for shard %s", segID, vchannel)
				}
				if seg.GetCollectionID() != collectionID || seg.GetLevel() == datapb.SegmentLevel_L0 || seg.GetIsFake() {
					continue
				}
				if truncated != 0 && seg.GetState() == commonpb.SegmentState_Dropped &&
					meta.SegmentEffectiveDmlTs(seg.SegmentInfo) <= truncated && meta.SegmentEffectiveTs(seg.SegmentInfo) <= truncated {
					continue
				}
				if seg.GetStorageVersion() != storage.StorageV3 || seg.GetManifestPath() == "" {
					return nil, 0, merr.WrapErrOperationNotSupportedMsg(
						"primary key index backfill requires StorageV3 segments; segment %d uses storage version %d",
						seg.GetID(), seg.GetStorageVersion())
				}
				segs = append(segs, seg)
			}
		}
	}
	slices.SortFunc(segs, func(a, b *meta.SegmentInfo) int {
		return cmp.Compare(a.GetID(), b.GetID())
	})
	return segs, coveredTs, nil
}

func (c *Controller) extractVChannelL0SegmentIDs(
	ctx context.Context,
	collectionID int64,
	vchannel string,
	cutTs, coveredTs uint64,
	coll *meta.CollectionInfo,
) []int64 {
	if c.deps.SelectSegments == nil {
		return nil
	}
	truncated := coll.LastTruncateTimeTicks[vchannel]
	all := c.deps.SelectSegments(ctx, collectionID, vchannel)
	var ids []int64
	for _, seg := range all {
		if seg.GetLevel() != datapb.SegmentLevel_L0 || seg.GetIsImporting() || seg.GetIsFake() ||
			seg.GetState() == commonpb.SegmentState_Importing {
			continue
		}
		if seg.GetManifestPath() == "" && len(seg.GetDeltalogs()) == 0 {
			continue
		}
		if truncated != 0 && seg.GetState() == commonpb.SegmentState_Dropped &&
			meta.SegmentEffectiveDmlTs(seg.SegmentInfo) <= truncated && meta.SegmentEffectiveTs(seg.SegmentInfo) <= truncated {
			continue
		}
		flushedOrCompacted := seg.GetState() == commonpb.SegmentState_Flushed ||
			(seg.GetState() == commonpb.SegmentState_Dropped && seg.GetCompacted())
		if !flushedOrCompacted {
			continue
		}
		if seg.GetPartitionID() != common.AllPartitionsID && len(coll.Partitions) > 0 && !slices.Contains(coll.Partitions, seg.GetPartitionID()) {
			continue
		}
		effTs := meta.SegmentEffectiveTs(seg.SegmentInfo)
		endTs := meta.SegmentEffectiveDmlTs(seg.SegmentInfo)
		if (cutTs == 0 || effTs <= cutTs) && (endTs == 0 || endTs > coveredTs) {
			ids = append(ids, seg.GetID())
		}
	}
	slices.Sort(ids)
	return ids
}

// partitionSegmentsIntoBatches splits segs into at most maxBatches balanced
// batches (each targeting batchSize segments, scaling batchSize linearly when
// len(segs) > batchSize*maxBatches so W <= maxBatches always holds).
func partitionSegmentsIntoBatches(segs []*meta.SegmentInfo, batchSize, maxBatches int) [][]*meta.SegmentInfo {
	n := len(segs)
	if n == 0 {
		return nil
	}
	if batchSize <= 0 {
		batchSize = 32
	}
	if maxBatches <= 0 {
		maxBatches = 32
	}
	numBatches := (n + batchSize - 1) / batchSize
	if numBatches > maxBatches {
		numBatches = maxBatches
	}
	// Distribute evenly by descending row count (greedy LPT) for balanced batches.
	ordered := slices.Clone(segs)
	slices.SortFunc(ordered, func(a, b *meta.SegmentInfo) int {
		return cmp.Or(cmp.Compare(b.GetNumOfRows(), a.GetNumOfRows()), cmp.Compare(a.GetID(), b.GetID()))
	})
	batches := make([][]*meta.SegmentInfo, numBatches)
	loads := make([]int64, numBatches)
	for _, seg := range ordered {
		best := 0
		for i := 1; i < numBatches; i++ {
			if loads[i] < loads[best] || (loads[i] == loads[best] && len(batches[i]) < len(batches[best])) {
				best = i
			}
		}
		batches[best] = append(batches[best], seg)
		loads[best] += max(seg.GetNumOfRows(), 1)
	}
	out := make([][]*meta.SegmentInfo, 0, numBatches)
	for _, b := range batches {
		if len(b) == 0 {
			continue
		}
		slices.SortFunc(b, func(a, b *meta.SegmentInfo) int {
			return cmp.Compare(a.GetID(), b.GetID())
		})
		out = append(out, b)
	}
	return out
}

func (c *Controller) reconcileScanning(ctx context.Context, job *pkindexpb.PKUniqueJobMeta, strategy ModeStrategy) {
	tasks := c.meta.ListTasks(job.GetJobId(), "")
	allFinished := true
	hasAnyScan := false
	for _, t := range tasks {
		if t.GetKind() != pkindexpb.PKTaskKind_PK_TASK_KIND_SCAN_SORT {
			continue
		}
		hasAnyScan = true
		switch t.GetState() {
		case pkindexpb.PKTaskState_PK_TASK_STATE_FAILED:
			c.failJob(ctx, job, t.GetFailCode(), t.GetFailReason())
			return
		case pkindexpb.PKTaskState_PK_TASK_STATE_INIT:
			allFinished = false
			c.maybeEnqueueTask(ctx, job, t)
		case pkindexpb.PKTaskState_PK_TASK_STATE_IN_PROGRESS:
			allFinished = false
		}
	}
	if !hasAnyScan || !allFinished {
		return
	}

	// Aggregate live_rows_per_seg and detect which vchannels produced non-empty
	// Coarse-SSTs.
	vcsWithCoarse := make(map[string]bool)
	for _, vc := range sortedKeys(job.GetVchannels()) {
		job.Vchannels[vc].LiveRowsPerSeg = make(map[int64]int64)
	}
	for _, t := range tasks {
		if t.GetKind() != pkindexpb.PKTaskKind_PK_TASK_KIND_SCAN_SORT {
			continue
		}
		vcState := job.Vchannels[t.GetVchannel()]
		if vcState != nil {
			for segID, rows := range t.GetScanSort().GetLiveRowsPerSeg() {
				vcState.LiveRowsPerSeg[segID] += rows
			}
		}
		if ref := t.GetScanSort().GetCoarseSst(); ref != nil && ref.GetNumEntries() > 0 && ref.GetSize() > 0 {
			vcsWithCoarse[t.GetVchannel()] = true
		}
	}

	// All rows deleted by L1/L0 deletes across every vchannel: 0-live-row fast path.
	if len(vcsWithCoarse) == 0 {
		nextState, err := strategy.OnZeroSegments(ctx, job)
		if err != nil {
			if isNonRetriableJobErr(err) {
				c.failJob(ctx, job, merr.Code(err), err.Error())
			}
			return
		}
		job.State = nextState
		if err := c.meta.SaveJob(ctx, job); err != nil {
			mlog.Warn(ctx, "failed to advance 0-live-row job to INSTALLING", mlog.FieldJobID(job.GetJobId()), mlog.Err(err))
			return
		}
		c.Notify(job.GetJobId())
		return
	}

	// Create 1 PKPlanSplitTask per vchannel that has non-empty Coarse-SSTs.
	cfg := c.config()
	var splitTasks []*pkindexpb.PKTaskMeta
	for _, vc := range sortedKeys(job.GetVchannels()) {
		if !vcsWithCoarse[vc] {
			continue
		}
		logicalID := SplitLogicalID(vc)
		if c.meta.GetTask(job.GetJobId(), logicalID) != nil {
			continue
		}
		attemptID, err := c.deps.Allocator.AllocID(ctx)
		if err != nil {
			mlog.Warn(ctx, "failed to allocate attempt_task_id for PlanSplit", mlog.FieldJobID(job.GetJobId()), mlog.Err(err))
			return
		}
		splitTasks = append(splitTasks, &pkindexpb.PKTaskMeta{
			LogicalId:     logicalID,
			JobId:         job.GetJobId(),
			Vchannel:      vc,
			Kind:          pkindexpb.PKTaskKind_PK_TASK_KIND_PLAN_SPLIT,
			AttemptTaskId: attemptID,
			RunId:         1,
			State:         pkindexpb.PKTaskState_PK_TASK_STATE_INIT,
			TaskSlot:      cfg.PlanSplitSlotUsage,
			Detail: &pkindexpb.PKTaskMeta_PlanSplit{
				PlanSplit: &pkindexpb.PlanSplitTaskMeta{
					TargetReducers: cfg.BackfillReducers,
				},
			},
		})
	}
	if len(splitTasks) > 0 {
		if err := c.meta.SaveTasks(ctx, splitTasks...); err != nil {
			mlog.Warn(ctx, "failed to save PlanSplit tasks", mlog.FieldJobID(job.GetJobId()), mlog.Err(err))
			return
		}
	}

	job.State = pkindexpb.PKJobState_PK_JOB_STATE_PLANNING_SPLIT
	if err := c.meta.SaveJob(ctx, job); err != nil {
		mlog.Warn(ctx, "failed to advance pk unique job to PLANNING_SPLIT", mlog.FieldJobID(job.GetJobId()), mlog.Err(err))
		return
	}
	for _, t := range c.meta.ListTasks(job.GetJobId(), "") {
		if t.GetKind() == pkindexpb.PKTaskKind_PK_TASK_KIND_PLAN_SPLIT &&
			t.GetState() == pkindexpb.PKTaskState_PK_TASK_STATE_INIT {
			c.maybeEnqueueTask(ctx, job, t)
		}
	}
	c.Notify(job.GetJobId())
}

func (c *Controller) reconcilePlanningSplit(ctx context.Context, job *pkindexpb.PKUniqueJobMeta) {
	tasks := c.meta.ListTasks(job.GetJobId(), "")
	var splitTasks []*pkindexpb.PKTaskMeta
	allReady := true

	for _, t := range tasks {
		if t.GetKind() != pkindexpb.PKTaskKind_PK_TASK_KIND_PLAN_SPLIT {
			continue
		}
		splitTasks = append(splitTasks, t)
		switch t.GetState() {
		case pkindexpb.PKTaskState_PK_TASK_STATE_FAILED:
			c.failJob(ctx, job, t.GetFailCode(), t.GetFailReason())
			return
		case pkindexpb.PKTaskState_PK_TASK_STATE_INIT:
			allReady = false
			c.maybeEnqueueTask(ctx, job, t)
		case pkindexpb.PKTaskState_PK_TASK_STATE_IN_PROGRESS:
			allReady = false
		case pkindexpb.PKTaskState_PK_TASK_STATE_FINISHED:
			// If DataCoord restarted after PlanSplit finished in etcd but before
			// advancing to MERGING, RAM-only splitCache is empty: re-run this
			// PlanSplit task deterministically.
			if c.getSplitPlan(job.GetJobId(), t.GetVchannel()) == nil {
				allReady = false
				if err := c.resetSplitTaskForRebuild(ctx, job, t); err != nil {
					mlog.Warn(ctx, "failed to reset PlanSplit task for splitCache rebuild",
						mlog.FieldJobID(job.GetJobId()), mlog.FieldVChannel(t.GetVchannel()), mlog.Err(err))
				}
			}
		}
	}
	if !allReady {
		return
	}

	cfg := c.config()
	var mergeTasks []*pkindexpb.PKTaskMeta
	for _, st := range splitTasks {
		vc := st.GetVchannel()
		plan := c.getSplitPlan(job.GetJobId(), vc)
		if plan == nil {
			return
		}
		totalCoarseBytes := c.totalCoarseBytes(job.GetJobId(), vc)
		idCount := rangeMergeOutputIDCount(totalCoarseBytes, cfg.TargetFileSize, plan.EffectiveReducers)
		for r := int32(0); r < plan.EffectiveReducers; r++ {
			logicalID := MergeLogicalID(vc, r)
			if c.meta.GetTask(job.GetJobId(), logicalID) != nil {
				continue
			}
			attemptID, err := c.deps.Allocator.AllocID(ctx)
			if err != nil {
				mlog.Warn(ctx, "failed to allocate attempt_task_id for RangeMerge", mlog.FieldJobID(job.GetJobId()), mlog.Err(err))
				return
			}
			idBegin, idEnd, err := c.deps.Allocator.AllocN(ctx, idCount)
			if err != nil {
				mlog.Warn(ctx, "failed to allocate output ID range for RangeMerge", mlog.FieldJobID(job.GetJobId()), mlog.Err(err))
				return
			}
			mergeTasks = append(mergeTasks, &pkindexpb.PKTaskMeta{
				LogicalId:     logicalID,
				JobId:         job.GetJobId(),
				Vchannel:      vc,
				Kind:          pkindexpb.PKTaskKind_PK_TASK_KIND_RANGE_MERGE,
				AttemptTaskId: attemptID,
				RunId:         1,
				State:         pkindexpb.PKTaskState_PK_TASK_STATE_INIT,
				TaskSlot:      cfg.RangeMergeSlotUsage,
				Detail: &pkindexpb.PKTaskMeta_RangeMerge{
					RangeMerge: &pkindexpb.RangeMergeTaskMeta{
						ReducerIndex:  r,
						OutputIdBegin: idBegin,
						OutputIdEnd:   idEnd,
					},
				},
			})
		}
	}
	if len(mergeTasks) > 0 {
		if err := c.meta.SaveTasks(ctx, mergeTasks...); err != nil {
			mlog.Warn(ctx, "failed to save RangeMerge tasks", mlog.FieldJobID(job.GetJobId()), mlog.Err(err))
			return
		}
	}

	job.State = pkindexpb.PKJobState_PK_JOB_STATE_MERGING
	if err := c.meta.SaveJob(ctx, job); err != nil {
		mlog.Warn(ctx, "failed to advance pk unique job to MERGING", mlog.FieldJobID(job.GetJobId()), mlog.Err(err))
		return
	}
	for _, t := range c.meta.ListTasks(job.GetJobId(), "") {
		if t.GetKind() == pkindexpb.PKTaskKind_PK_TASK_KIND_RANGE_MERGE &&
			t.GetState() == pkindexpb.PKTaskState_PK_TASK_STATE_INIT {
			c.maybeEnqueueTask(ctx, job, t)
		}
	}
	c.Notify(job.GetJobId())
}

func (c *Controller) reconcileMerging(ctx context.Context, job *pkindexpb.PKUniqueJobMeta, strategy ModeStrategy) {
	tasks := c.meta.ListTasks(job.GetJobId(), "")
	var mergeTasks []*pkindexpb.PKTaskMeta
	splitByVC := make(map[string]*pkindexpb.PKTaskMeta)
	unfinishedMergeVCs := make(map[string]bool)

	for _, t := range tasks {
		switch t.GetKind() {
		case pkindexpb.PKTaskKind_PK_TASK_KIND_PLAN_SPLIT:
			splitByVC[t.GetVchannel()] = t
		case pkindexpb.PKTaskKind_PK_TASK_KIND_RANGE_MERGE:
			mergeTasks = append(mergeTasks, t)
			if t.GetState() == pkindexpb.PKTaskState_PK_TASK_STATE_FAILED {
				c.failJob(ctx, job, t.GetFailCode(), t.GetFailReason())
				return
			}
			if t.GetState() != pkindexpb.PKTaskState_PK_TASK_STATE_FINISHED {
				unfinishedMergeVCs[t.GetVchannel()] = true
			}
		}
	}

	// If any PlanSplit rebuild task failed permanently, fail the job.
	for _, st := range splitByVC {
		if st.GetState() == pkindexpb.PKTaskState_PK_TASK_STATE_FAILED {
			c.failJob(ctx, job, st.GetFailCode(), st.GetFailReason())
			return
		}
	}

	// Restart recovery check: if any vchannel still has non-FINISHED RangeMerge
	// tasks and RAM-only splitCache is empty, reset ONLY that vchannel's
	// PlanSplit task to deterministically rebuild splitCache without resetting
	// any completed RangeMerge slices.
	waitingSplitRebuild := make(map[string]bool)
	for vc := range unfinishedMergeVCs {
		if c.getSplitPlan(job.GetJobId(), vc) != nil {
			continue
		}
		waitingSplitRebuild[vc] = true
		st := splitByVC[vc]
		if st == nil {
			c.failJob(ctx, job, merr.Code(merr.ErrDataIntegrity), "missing PlanSplit task meta during MERGING restart recovery for "+vc)
			return
		}
		switch st.GetState() {
		case pkindexpb.PKTaskState_PK_TASK_STATE_FINISHED:
			if err := c.resetSplitTaskForRebuild(ctx, job, st); err != nil {
				mlog.Warn(ctx, "failed to reset PlanSplit for MERGING splitCache rebuild",
					mlog.FieldJobID(job.GetJobId()), mlog.FieldVChannel(vc), mlog.Err(err))
			}
		case pkindexpb.PKTaskState_PK_TASK_STATE_INIT:
			c.maybeEnqueueTask(ctx, job, st)
		}
	}

	// Enqueue any INIT RangeMerge tasks whose vchannel has its splitCache ready.
	for _, t := range mergeTasks {
		if t.GetState() == pkindexpb.PKTaskState_PK_TASK_STATE_INIT && !waitingSplitRebuild[t.GetVchannel()] {
			c.maybeEnqueueTask(ctx, job, t)
		}
	}

	if len(unfinishedMergeVCs) > 0 {
		return
	}

	// All RangeMerge tasks across all vchannels are FINISHED.
	nextState, err := strategy.OnMergeCompleted(ctx, job, mergeTasks)
	if err != nil {
		if isNonRetriableJobErr(err) {
			c.failJob(ctx, job, merr.Code(err), err.Error())
		}
		return
	}
	job.State = nextState
	if err := c.meta.SaveJob(ctx, job); err != nil {
		mlog.Warn(ctx, "failed to advance pk unique job after MERGING", mlog.FieldJobID(job.GetJobId()), mlog.Err(err))
		return
	}
	c.deleteSplitPlan(job.GetJobId())
	c.Notify(job.GetJobId())
}

func (c *Controller) resetSplitTaskForRebuild(ctx context.Context, job *pkindexpb.PKUniqueJobMeta, st *pkindexpb.PKTaskMeta) error {
	attemptID, err := c.deps.Allocator.AllocID(ctx)
	if err != nil {
		return err
	}
	st.AttemptTaskId = attemptID
	st.RunId++
	st.State = pkindexpb.PKTaskState_PK_TASK_STATE_INIT
	st.NodeId = 0
	st.FailReason = ""
	st.FailCode = 0
	st.Retriable = false
	if err := c.meta.SaveTasks(ctx, st); err != nil {
		return err
	}
	mlog.Info(ctx, "rebuilding RAM splitCache via deterministic PlanSplit task",
		mlog.FieldJobID(job.GetJobId()),
		mlog.FieldVChannel(st.GetVchannel()),
		mlog.FieldTaskID(attemptID),
		mlog.Int64("runID", st.GetRunId()))
	c.maybeEnqueueTask(ctx, job, st)
	return nil
}

func (c *Controller) reconcilePostMerge(ctx context.Context, job *pkindexpb.PKUniqueJobMeta, strategy ModeStrategy) {
	nextState, done, err := strategy.StepPostMerge(ctx, job)
	if err != nil {
		if isNonRetriableJobErr(err) {
			c.failJob(ctx, job, merr.Code(err), err.Error())
			return
		}
		mlog.RatedWarn(ctx, rate.Limit(1), "pk unique job post-merge step hit transient error; will retry",
			mlog.FieldCollectionID(job.GetCollectionId()),
			mlog.FieldJobID(job.GetJobId()),
			mlog.String("state", job.GetState().String()),
			mlog.Err(err))
		return
	}

	if done {
		// Re-read to avoid clobbering any callback fields before saving COMPLETED.
		latest := c.meta.GetJob(job.GetJobId())
		if latest != nil {
			job = latest
		}
		job.State = pkindexpb.PKJobState_PK_JOB_STATE_COMPLETED
		if err := c.meta.SaveJob(ctx, job); err != nil {
			mlog.Warn(ctx, "failed to persist COMPLETED state for pk unique job",
				mlog.FieldJobID(job.GetJobId()), mlog.Err(err))
			return
		}
		c.releaseDataViewRefs(job.GetJobId())
		c.deleteSplitPlan(job.GetJobId())
		c.clearTaskRetries(job.GetJobId())
		if c.deps.StagingCleaner != nil {
			prefix := pkindex.StagingJobDir(c.deps.RootPath, job.GetCollectionId(), job.GetJobId())
			if err := c.deps.StagingCleaner.RemoveWithPrefix(ctx, prefix); err != nil {
				mlog.Warn(ctx, "best-effort cleanup of completed job staging dir failed; staging GC will reclaim",
					mlog.FieldCollectionID(job.GetCollectionId()),
					mlog.FieldJobID(job.GetJobId()),
					mlog.String("prefix", prefix),
					mlog.Err(err))
			}
		}
		mlog.Info(ctx, "pk unique job completed",
			mlog.FieldCollectionID(job.GetCollectionId()),
			mlog.FieldIndexID(job.GetIndexId()),
			mlog.FieldJobID(job.GetJobId()))
		return
	}

	if nextState == pkindexpb.PKJobState_PK_JOB_STATE_FAILED {
		latest := c.meta.GetJob(job.GetJobId())
		if latest != nil {
			job = latest
		}
		_ = strategy.CleanupOnFail(ctx, job, c.meta.ListTasks(job.GetJobId(), ""))
		return
	}

	if nextState != job.GetState() {
		job.State = nextState
		if err := c.meta.SaveJob(ctx, job); err != nil {
			mlog.Warn(ctx, "failed to persist pk unique job post-merge transition",
				mlog.FieldJobID(job.GetJobId()), mlog.String("nextState", nextState.String()), mlog.Err(err))
			return
		}
		c.Notify(job.GetJobId())
	}
}

func (c *Controller) failJob(ctx context.Context, job *pkindexpb.PKUniqueJobMeta, failCode int32, failReason string) {
	if failCode == 0 {
		failCode = merr.Code(merr.ErrServiceInternal)
	}
	if failReason == "" {
		failReason = "pk unique job failed"
	}
	job.State = pkindexpb.PKJobState_PK_JOB_STATE_FAILED
	job.FailCode = failCode
	job.FailReason = failReason
	if err := c.meta.SaveJob(ctx, job); err != nil {
		mlog.Warn(ctx, "failed to persist FAILED state for pk unique job",
			mlog.FieldJobID(job.GetJobId()), mlog.Int32("failCode", failCode), mlog.Err(err))
		return
	}
	mlog.Warn(ctx, "pk unique job failed",
		mlog.FieldCollectionID(job.GetCollectionId()),
		mlog.FieldIndexID(job.GetIndexId()),
		mlog.FieldJobID(job.GetJobId()),
		mlog.Int32("failCode", failCode),
		mlog.String("failReason", failReason))
	if strategy := c.modes[job.GetMode()]; strategy != nil {
		_ = strategy.CleanupOnFail(ctx, job, c.meta.ListTasks(job.GetJobId(), ""))
	} else {
		c.releaseDataViewRefs(job.GetJobId())
		c.deleteSplitPlan(job.GetJobId())
		c.clearTaskRetries(job.GetJobId())
	}
}

func (c *Controller) maybeEnqueueTask(ctx context.Context, job *pkindexpb.PKUniqueJobMeta, t *pkindexpb.PKTaskMeta) {
	if c.scheduler == nil {
		return
	}
	// If a previous CreateTask failure couldn't persist rotation, rotate now
	// BEFORE ever re-enqueuing so the old attempt_task_id is never reused on Hummer.
	if c.consumeMustRotate(t.GetJobId(), t.GetLogicalId()) {
		rotated, err := c.rotateTaskAttemptMeta(ctx, t)
		if err != nil {
			c.markMustRotate(t.GetJobId(), t.GetLogicalId())
			mlog.Warn(ctx, "deferred attempt_task_id rotation failed; will retry",
				mlog.FieldJobID(t.GetJobId()), mlog.String("logicalID", t.GetLogicalId()), mlog.Err(err))
			return
		}
		t = rotated
	}
	if c.isTaskInRetryBackoff(t.GetJobId(), t.GetLogicalId()) {
		return
	}
	c.enqueueTaskRunner(job, t)
}

func (c *Controller) enqueueTaskRunner(job *pkindexpb.PKUniqueJobMeta, t *pkindexpb.PKTaskMeta) {
	numCoarse := 0
	if t.GetKind() == pkindexpb.PKTaskKind_PK_TASK_KIND_RANGE_MERGE {
		numCoarse = c.countCoarseSSTs(job.GetJobId(), t.GetVchannel())
	}
	c.scheduler.Enqueue(newAttemptRunner(c, t, numCoarse))
}

func (c *Controller) rotateTaskAttemptMeta(ctx context.Context, tm *pkindexpb.PKTaskMeta) (*pkindexpb.PKTaskMeta, error) {
	if c.deps.Allocator == nil {
		return nil, merr.WrapErrServiceUnavailableMsg("allocator is not initialized")
	}
	var lastErr error
	for range rotatePersistRetries {
		updated := proto.CloneOf(tm)
		newAttemptID, err := c.deps.Allocator.AllocID(ctx)
		if err != nil {
			lastErr = err
			continue
		}
		switch updated.GetKind() {
		case pkindexpb.PKTaskKind_PK_TASK_KIND_SCAN_SORT:
			newSSTID, err := c.deps.Allocator.AllocID(ctx)
			if err != nil {
				lastErr = err
				continue
			}
			updated.GetScanSort().OutputSstId = newSSTID
		case pkindexpb.PKTaskKind_PK_TASK_KIND_RANGE_MERGE:
			count := updated.GetRangeMerge().GetOutputIdEnd() - updated.GetRangeMerge().GetOutputIdBegin()
			if count <= 0 {
				count = minRangeMergeOutputIDs
			}
			begin, end, err := c.deps.Allocator.AllocN(ctx, count)
			if err != nil {
				lastErr = err
				continue
			}
			updated.GetRangeMerge().OutputIdBegin = begin
			updated.GetRangeMerge().OutputIdEnd = end
		}
		updated.AttemptTaskId = newAttemptID
		updated.RunId++
		updated.State = pkindexpb.PKTaskState_PK_TASK_STATE_INIT
		updated.NodeId = 0
		updated.FailReason = ""
		updated.FailCode = 0
		updated.Retriable = false
		if err := c.meta.SaveTasks(ctx, updated); err != nil {
			lastErr = err
			continue
		}
		return updated, nil
	}
	return nil, lastErr
}

func (c *Controller) totalCoarseBytes(jobID int64, vchannel string) int64 {
	var total int64
	for _, t := range c.meta.ListTasks(jobID, vchannel) {
		if t.GetKind() == pkindexpb.PKTaskKind_PK_TASK_KIND_SCAN_SORT {
			total += t.GetScanSort().GetCoarseSst().GetSize()
		}
	}
	return total
}

func (c *Controller) countCoarseSSTs(jobID int64, vchannel string) int {
	n := 0
	for _, t := range c.meta.ListTasks(jobID, vchannel) {
		if t.GetKind() == pkindexpb.PKTaskKind_PK_TASK_KIND_SCAN_SORT &&
			t.GetScanSort().GetCoarseSst().GetNumEntries() > 0 {
			n++
		}
	}
	return n
}

// --- Per-vchannel DataViewRef tracking ---

func (c *Controller) putDataViewRef(jobID int64, vchannel string, ref dataview.DataViewRef) {
	if ref == nil {
		return
	}
	c.dvRefMu.Lock()
	byVC := c.dvRefs[jobID]
	if byVC == nil {
		byVC = make(map[string]dataview.DataViewRef)
		c.dvRefs[jobID] = byVC
	}
	old := byVC[vchannel]
	byVC[vchannel] = ref
	c.dvRefMu.Unlock()
	if old != nil && old != ref {
		old.Deref()
	}
}

func (c *Controller) getOrAcquireDataViewRef(
	ctx context.Context,
	jobID, collectionID int64,
	vchannel string,
	version *viewpb.DataVersion,
) (dataview.DataViewRef, error) {
	c.dvRefMu.Lock()
	ref := c.dvRefs[jobID][vchannel]
	c.dvRefMu.Unlock()
	if ref != nil {
		return ref, nil
	}
	if version == nil {
		return nil, merr.WrapErrDataIntegrityMsg("missing pinned DataVersion for pk unique job %d vchannel %s", jobID, vchannel)
	}
	if c.deps.DataViewManager == nil {
		return nil, merr.WrapErrServiceUnavailableMsg("DataViewManager is not initialized")
	}
	acquired, err := c.deps.DataViewManager.Get(ctx, collectionID, version)
	if err != nil {
		return nil, err
	}
	if acquired == nil {
		return nil, merr.WrapErrDataIntegrityMsg("pinned DataView %v missing for pk unique job %d vchannel %s", version, jobID, vchannel)
	}
	c.putDataViewRef(jobID, vchannel, acquired)
	return acquired, nil
}

func (c *Controller) takeDataViewRefs(jobID int64) []dataview.DataViewRef {
	c.dvRefMu.Lock()
	byVC := c.dvRefs[jobID]
	delete(c.dvRefs, jobID)
	c.dvRefMu.Unlock()
	if len(byVC) == 0 {
		return nil
	}
	refs := make([]dataview.DataViewRef, 0, len(byVC))
	for _, ref := range byVC {
		if ref != nil {
			refs = append(refs, ref)
		}
	}
	return refs
}

func (c *Controller) releaseDataViewRefs(jobID int64) {
	for _, ref := range c.takeDataViewRefs(jobID) {
		ref.Deref()
	}
}

func (c *Controller) releaseAllDataViewRefs() {
	c.dvRefMu.Lock()
	all := c.dvRefs
	c.dvRefs = make(map[int64]map[string]dataview.DataViewRef)
	c.dvRefMu.Unlock()
	for _, byVC := range all {
		for _, ref := range byVC {
			if ref != nil {
				ref.Deref()
			}
		}
	}
}

// --- RAM-only splitCache ---

func (c *Controller) putSplitPlan(jobID int64, vchannel string, splitKeys [][]byte, effectiveReducers int32) {
	clonedKeys := make([][]byte, len(splitKeys))
	for i, k := range splitKeys {
		clonedKeys[i] = slices.Clone(k)
	}
	c.splitMu.Lock()
	byVC := c.splitCache[jobID]
	if byVC == nil {
		byVC = make(map[string]*SplitPlan)
		c.splitCache[jobID] = byVC
	}
	byVC[vchannel] = &SplitPlan{
		SplitKeys:         clonedKeys,
		EffectiveReducers: effectiveReducers,
	}
	c.splitMu.Unlock()
}

func (c *Controller) getSplitPlan(jobID int64, vchannel string) *SplitPlan {
	c.splitMu.RLock()
	defer c.splitMu.RUnlock()
	plan := c.splitCache[jobID][vchannel]
	if plan == nil {
		return nil
	}
	keys := make([][]byte, len(plan.SplitKeys))
	for i, k := range plan.SplitKeys {
		keys[i] = slices.Clone(k)
	}
	return &SplitPlan{
		SplitKeys:         keys,
		EffectiveReducers: plan.EffectiveReducers,
	}
}

func (c *Controller) deleteSplitPlan(jobID int64) {
	c.splitMu.Lock()
	delete(c.splitCache, jobID)
	c.splitMu.Unlock()
}

// --- Per-logical-task retry tracking ---

func (c *Controller) incMissingPayloadRetry(jobID int64, logicalID string) int {
	key := taskRetryKey{jobID: jobID, logicalID: logicalID}
	c.retryMu.Lock()
	defer c.retryMu.Unlock()
	c.missingPayloadRetries[key]++
	return c.missingPayloadRetries[key]
}

func (c *Controller) recordLogicalRetry(jobID int64, logicalID string) {
	cfg := c.config()
	if cfg.RetryBackoffBase <= 0 {
		return
	}
	key := taskRetryKey{jobID: jobID, logicalID: logicalID}
	c.retryMu.Lock()
	defer c.retryMu.Unlock()
	bo := c.retryBackoffs[key]
	bo.attempts++
	delay := cfg.RetryBackoffBase
	if shift := bo.attempts - 1; shift < 30 {
		delay <<= shift
	} else {
		delay = cfg.RetryBackoffMax
	}
	if cfg.RetryBackoffMax > 0 && delay > cfg.RetryBackoffMax {
		delay = cfg.RetryBackoffMax
	}
	bo.notBefore = c.now().Add(delay)
	c.retryBackoffs[key] = bo
}

func (c *Controller) isTaskInRetryBackoff(jobID int64, logicalID string) bool {
	key := taskRetryKey{jobID: jobID, logicalID: logicalID}
	c.retryMu.Lock()
	defer c.retryMu.Unlock()
	bo, ok := c.retryBackoffs[key]
	return ok && c.now().Before(bo.notBefore)
}

func (c *Controller) resetTaskRetry(jobID int64, logicalID string) {
	key := taskRetryKey{jobID: jobID, logicalID: logicalID}
	c.retryMu.Lock()
	delete(c.missingPayloadRetries, key)
	delete(c.retryBackoffs, key)
	delete(c.mustRotate, key)
	c.retryMu.Unlock()
}

func (c *Controller) markMustRotate(jobID int64, logicalID string) {
	key := taskRetryKey{jobID: jobID, logicalID: logicalID}
	c.retryMu.Lock()
	c.mustRotate[key] = struct{}{}
	c.retryMu.Unlock()
}

func (c *Controller) consumeMustRotate(jobID int64, logicalID string) bool {
	key := taskRetryKey{jobID: jobID, logicalID: logicalID}
	c.retryMu.Lock()
	defer c.retryMu.Unlock()
	_, ok := c.mustRotate[key]
	if ok {
		delete(c.mustRotate, key)
	}
	return ok
}

func (c *Controller) clearTaskRetries(jobID int64) {
	c.retryMu.Lock()
	for k := range c.missingPayloadRetries {
		if k.jobID == jobID {
			delete(c.missingPayloadRetries, k)
		}
	}
	for k := range c.retryBackoffs {
		if k.jobID == jobID {
			delete(c.retryBackoffs, k)
		}
	}
	for k := range c.mustRotate {
		if k.jobID == jobID {
			delete(c.mustRotate, k)
		}
	}
	c.retryMu.Unlock()
}

// --- Helpers ---

func stagingModeDir(mode pkindexpb.PKJobMode) string {
	if mode == pkindexpb.PKJobMode_PK_JOB_MODE_DEDUP {
		return pkindex.StagingModeDedup
	}
	return pkindex.StagingModeBackfill
}

func (c *Controller) needsTerminalReconcile(job *pkindexpb.PKUniqueJobMeta) bool {
	if !c.isCollectionCreated(job.GetCollectionId()) {
		return true
	}
	if job.GetState() == pkindexpb.PKJobState_PK_JOB_STATE_FAILED &&
		job.GetMode() == pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL &&
		c.isIndexLive(job.GetCollectionId(), job.GetIndexId()) {
		return true
	}
	return false
}

func isNonRetriableJobErr(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, merr.ErrDuplicatePrimaryKey) ||
		errors.Is(err, merr.ErrOperationNotSupported) ||
		errors.Is(err, merr.ErrDataIntegrity) ||
		errors.Is(err, pkindex.ErrCorrupted) ||
		errors.Is(err, manifest.ErrStaleEdit) ||
		errors.Is(err, merr.ErrServiceUnimplemented) ||
		errors.Is(err, merr.ErrParameterInvalid) ||
		errors.Is(err, merr.ErrCollectionNotFound) ||
		errors.Is(err, merr.ErrServiceInternal) ||
		merr.IsNonRetryableErr(err)
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

func compareDataVersion(a, b *viewpb.DataVersion) int {
	if a == nil && b == nil {
		return 0
	}
	if a == nil {
		return -1
	}
	if b == nil {
		return 1
	}
	return cmp.Or(
		cmp.Compare(a.GetStreamingVersion(), b.GetStreamingVersion()),
		cmp.Compare(a.GetCompactVersion(), b.GetCompactVersion()),
	)
}
