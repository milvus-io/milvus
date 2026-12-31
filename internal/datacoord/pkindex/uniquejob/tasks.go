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
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	"github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/sst"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const (
	maxMissingPayloadRetries = 3
	maxConsecutiveQueryErrs  = 5
	rotatePersistRetries     = 3
)

// attemptRunner is the thin GlobalScheduler adapter for one logical task
// attempt. Its attemptTaskID is immutable for its lifetime; on Hummer Retry,
// None, CreateTask failure, or empty-payload Failed (Hummer restart), it
// rotates to a new attempt_task_id in meta, exits GlobalScheduler cleanly via
// taskcommon.None, and notifies Controller to enqueue the new attempt.
type attemptRunner struct {
	c             *Controller
	jobID         int64
	logicalID     string
	vchannel      string
	kind          pkindexpb.PKTaskKind
	attemptTaskID int64
	runID         int64
	taskSlot      int64
	resource      taskcommon.Resource
	times         *taskcommon.Times

	mu                   sync.Mutex
	state                taskcommon.State
	nodeID               int64
	processed            int64
	consecutiveQueryErrs int
}

var (
	_ task.Task              = (*attemptRunner)(nil)
	_ task.PublishingTask    = (*attemptRunner)(nil)
	_ task.NodeMemoryBounded = (*attemptRunner)(nil)
)

func newAttemptRunner(c *Controller, tm *pkindexpb.PKTaskMeta, numCoarseSSTs int) *attemptRunner {
	state := taskcommon.Init
	nodeID := int64(task.NullNodeID)
	if tm.GetState() == pkindexpb.PKTaskState_PK_TASK_STATE_IN_PROGRESS {
		state = taskcommon.InProgress
		nodeID = tm.GetNodeId()
		if nodeID <= 0 {
			nodeID = task.NullNodeID
		}
	}
	var res taskcommon.Resource
	switch tm.GetKind() {
	case pkindexpb.PKTaskKind_PK_TASK_KIND_PLAN_SPLIT:
		res = planSplitResource()
	case pkindexpb.PKTaskKind_PK_TASK_KIND_RANGE_MERGE:
		res = rangeMergeResource(numCoarseSSTs)
	default:
		res = scanSortResource()
	}
	slot := tm.GetTaskSlot()
	if slot <= 0 {
		slot = 1
	}
	return &attemptRunner{
		c:             c,
		jobID:         tm.GetJobId(),
		logicalID:     tm.GetLogicalId(),
		vchannel:      tm.GetVchannel(),
		kind:          tm.GetKind(),
		attemptTaskID: tm.GetAttemptTaskId(),
		runID:         tm.GetRunId(),
		taskSlot:      slot,
		resource:      res,
		times:         taskcommon.NewTimes(),
		state:         state,
		nodeID:        nodeID,
	}
}

func (r *attemptRunner) GetTaskID() int64 { return r.attemptTaskID }

func (r *attemptRunner) GetTaskType() taskcommon.Type {
	switch r.kind {
	case pkindexpb.PKTaskKind_PK_TASK_KIND_SCAN_SORT:
		return taskcommon.PKScanSort
	case pkindexpb.PKTaskKind_PK_TASK_KIND_PLAN_SPLIT:
		return taskcommon.PKPlanSplit
	case pkindexpb.PKTaskKind_PK_TASK_KIND_RANGE_MERGE:
		return taskcommon.PKRangeMerge
	default:
		return taskcommon.PKScanSort
	}
}

func (r *attemptRunner) GetTaskSlot() int64 { return r.taskSlot }

func (r *attemptRunner) GetTaskResource() taskcommon.Resource { return r.resource }

func (r *attemptRunner) NodeMemoryShare() float64 {
	if r.kind == pkindexpb.PKTaskKind_PK_TASK_KIND_PLAN_SPLIT {
		return 0
	}
	return uniqueTaskMemoryShare
}

func (r *attemptRunner) GetTaskVersion() int64 { return r.runID }

func (r *attemptRunner) GetTaskState() taskcommon.State {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.state
}

func (r *attemptRunner) setState(state taskcommon.State) {
	r.mu.Lock()
	r.state = state
	r.mu.Unlock()
}

func (r *attemptRunner) getNodeID() int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.nodeID
}

func (r *attemptRunner) SetTaskTime(tt taskcommon.TimeType, tm time.Time) {
	r.times.SetTaskTime(tt, tm)
}
func (r *attemptRunner) GetTaskTime(tt taskcommon.TimeType) time.Time { return tt.GetTaskTime(r.times) }

func (r *attemptRunner) logFields(extra ...mlog.Field) []mlog.Field {
	base := []mlog.Field{
		mlog.FieldJobID(r.jobID),
		mlog.String("logicalID", r.logicalID),
		mlog.FieldVChannel(r.vchannel),
		mlog.FieldTaskID(r.attemptTaskID),
		mlog.Int64("runID", r.runID),
		mlog.String("kind", r.kind.String()),
	}
	return append(base, extra...)
}

// CreateTaskOnWorker constructs a fresh payload on the fly and dispatches it
// to nodeID. Any CreateTask RPC failure rotates attempt_task_id so Hummer
// never rejects a retried task with "already exists".
func (r *attemptRunner) CreateTaskOnWorker(nodeID int64, cluster session.Cluster, resource taskcommon.Resource) {
	ctx := r.c.ctx
	job := r.c.meta.GetJob(r.jobID)
	tm := r.c.meta.GetTask(r.jobID, r.logicalID)
	if job == nil || IsTerminalJobState(job.GetState()) ||
		tm == nil || IsTerminalTaskState(tm.GetState()) ||
		tm.GetAttemptTaskId() != r.attemptTaskID {
		r.setState(taskcommon.None)
		return
	}

	cipherCtx, err := r.resolveCipherContext(ctx, job.GetCollectionId())
	if err != nil {
		if isNonRetriableCipherErr(err) {
			r.persistTerminalFailure(ctx, merr.Code(err), err.Error())
			return
		}
		mlog.Warn(ctx, "pk unique task encryption context transiently unavailable", r.logFields(mlog.Err(err))...)
		return
	}

	var createErr error
	switch r.kind {
	case pkindexpb.PKTaskKind_PK_TASK_KIND_SCAN_SORT:
		req, buildErr := r.buildScanSortRequest(ctx, job, tm, cipherCtx)
		if buildErr != nil {
			r.handlePreDispatchBuildErr(ctx, buildErr)
			return
		}
		createErr = cluster.CreatePKScanSort(nodeID, req, r.taskSlot, resource)

	case pkindexpb.PKTaskKind_PK_TASK_KIND_PLAN_SPLIT:
		req, buildErr := r.buildPlanSplitRequest(job, tm, cipherCtx)
		if buildErr != nil {
			r.handlePreDispatchBuildErr(ctx, buildErr)
			return
		}
		createErr = cluster.CreatePKPlanSplit(nodeID, req, r.runID, r.taskSlot, resource)

	case pkindexpb.PKTaskKind_PK_TASK_KIND_RANGE_MERGE:
		req, missingSplit, buildErr := r.buildRangeMergeRequest(job, tm, cipherCtx)
		if missingSplit {
			// RAM-only splitCache was lost on DataCoord restart; retire this
			// INIT attempt and wake Controller to rebuild splitCache via PlanSplit.
			r.setState(taskcommon.None)
			r.c.Notify(r.jobID)
			return
		}
		if buildErr != nil {
			r.handlePreDispatchBuildErr(ctx, buildErr)
			return
		}
		createErr = cluster.CreatePKRangeMerge(nodeID, req, r.taskSlot, resource)

	default:
		r.persistTerminalFailure(ctx, merr.Code(merr.ErrServiceInternal), "unsupported pk unique task kind")
		return
	}

	if createErr != nil {
		if errors.Is(createErr, merr.ErrOperationNotSupported) || errors.Is(createErr, merr.ErrServiceUnimplemented) {
			mlog.Warn(ctx, "pk unique task rejected permanently by worker", r.logFields(mlog.FieldNodeID(nodeID), mlog.Err(createErr))...)
			r.persistTerminalFailure(ctx, merr.Code(createErr), createErr.Error())
			return
		}
		mlog.Warn(ctx, "pk unique CreateTask RPC failed; rotating attempt_task_id",
			r.logFields(mlog.FieldNodeID(nodeID), mlog.Err(createErr))...)
		r.rotateAttempt(ctx, cluster, nodeID, true, true)
		return
	}

	tm.State = pkindexpb.PKTaskState_PK_TASK_STATE_IN_PROGRESS
	tm.NodeId = nodeID
	if err := r.c.meta.SaveTasks(ctx, tm); err != nil {
		mlog.Warn(ctx, "failed to persist IN_PROGRESS state after CreateTask; rotating attempt_task_id",
			r.logFields(mlog.FieldNodeID(nodeID), mlog.Err(err))...)
		r.rotateAttempt(ctx, cluster, nodeID, true, true)
		return
	}

	r.mu.Lock()
	r.state = taskcommon.InProgress
	r.nodeID = nodeID
	r.consecutiveQueryErrs = 0
	r.mu.Unlock()
	mlog.Info(ctx, "pk unique task dispatched", r.logFields(mlog.FieldNodeID(nodeID))...)
}

func (r *attemptRunner) handlePreDispatchBuildErr(ctx context.Context, err error) {
	if isNonRetriableJobErr(err) {
		r.persistTerminalFailure(ctx, merr.Code(err), err.Error())
		return
	}
	mlog.Warn(ctx, "pk unique task request build hit transient error; will retry", r.logFields(mlog.Err(err))...)
}

func (r *attemptRunner) resolveCipherContext(ctx context.Context, collectionID int64) (*pkindexpb.CipherContext, error) {
	if r.c.deps.PluginContextOf == nil {
		return &pkindexpb.CipherContext{}, nil
	}
	ezID, pluginCtx, err := r.c.deps.PluginContextOf(ctx, collectionID)
	if err != nil {
		return nil, err
	}
	if ezID < 0 {
		return nil, merr.WrapErrServiceInternalMsg("invalid negative encryption zone id %d for collection %d", ezID, collectionID)
	}
	if ezID > 0 && len(pluginCtx) == 0 {
		return nil, merr.WrapErrServiceUnavailableMsg("missing plugin context for encrypted collection %d ezID %d", collectionID, ezID)
	}
	return &pkindexpb.CipherContext{
		PluginContext: pluginCtx,
		EzId:          ezID,
	}, nil
}

func isNonRetriableCipherErr(err error) bool {
	if err == nil {
		return false
	}
	if !merr.IsMilvusError(err) || merr.IsRetryableErr(err) || merr.IsCanceledOrTimeout(err) || errors.Is(err, pkindex.ErrUnavailable) {
		return false
	}
	return true
}

func (r *attemptRunner) buildScanSortRequest(
	ctx context.Context,
	job *pkindexpb.PKUniqueJobMeta,
	tm *pkindexpb.PKTaskMeta,
	cipherCtx *pkindexpb.CipherContext,
) (*pkindexpb.PKScanSortRequest, error) {
	vcState := job.GetVchannels()[r.vchannel]
	if vcState == nil {
		return nil, merr.WrapErrDataIntegrityMsg("missing vchannel state %s for job %d", r.vchannel, job.GetJobId())
	}
	coll := r.c.getCollection(job.GetCollectionId())
	if coll == nil || coll.Schema == nil {
		return nil, merr.WrapErrCollectionNotFound(job.GetCollectionId())
	}
	projectedSchema, err := buildProjectedSchema(coll.Schema)
	if err != nil {
		return nil, err
	}

	pinnedVersions := make(map[int64]int64)
	if vcState.GetVchannelSourceDataVersion() != nil && r.c.deps.DataViewManager != nil {
		ref, err := r.c.getOrAcquireDataViewRef(ctx, job.GetJobId(), job.GetCollectionId(), r.vchannel, vcState.GetVchannelSourceDataVersion())
		if err != nil {
			return nil, err
		}
		for _, shard := range ref.DataView().GetShards() {
			if shard.GetVchannel() != r.vchannel {
				continue
			}
			for _, part := range shard.GetPartitions() {
				for i, segID := range part.GetSegmentIds() {
					if i < len(part.GetSegmentManifestVersions()) {
						pinnedVersions[segID] = part.GetSegmentManifestVersions()[i]
					}
				}
			}
		}
	}

	scanMeta := tm.GetScanSort()
	segments := make([]*pkindexpb.SegmentScanInput, 0, len(scanMeta.GetSegmentIds()))
	for _, segID := range scanMeta.GetSegmentIds() {
		seg := r.c.getSegment(ctx, segID)
		if seg == nil {
			return nil, merr.WrapErrDataIntegrityMsg("pinned segment %d missing for pk unique job %d", segID, job.GetJobId())
		}
		if seg.GetStorageVersion() != storage.StorageV3 || seg.GetManifestPath() == "" {
			return nil, merr.WrapErrOperationNotSupportedMsg("segment %d lacks StorageV3 manifest_path", segID)
		}
		manifestPath := seg.GetManifestPath()
		if pinnedVer := pinnedVersions[segID]; pinnedVer > 0 {
			base, currentVer, err := packed.UnmarshalManifestPath(manifestPath)
			if err == nil && base != "" && currentVer >= pinnedVer {
				manifestPath = packed.MarshalManifestPath(base, pinnedVer)
			}
		}
		segments = append(segments, &pkindexpb.SegmentScanInput{
			SegmentId:       segID,
			PartitionId:     seg.GetPartitionID(),
			ManifestPath:    manifestPath,
			CommitTimestamp: seg.GetCommitTimestamp(),
		})
	}

	l0Inputs := make([]*pkindexpb.L0DeltaInput, 0, len(vcState.GetL0SegmentIds()))
	for _, l0ID := range vcState.GetL0SegmentIds() {
		seg := r.c.getSegment(ctx, l0ID)
		if seg == nil {
			return nil, merr.WrapErrDataIntegrityMsg("pinned L0 segment %d missing for pk unique job %d", l0ID, job.GetJobId())
		}
		info := proto.CloneOf(seg.SegmentInfo)
		if info.GetManifestPath() == "" && len(info.GetDeltalogs()) > 0 {
			if err := binlog.DecompressBinLogs(info); err != nil {
				return nil, merr.WrapErrDataIntegrity(err, "decompress L0 deltalogs for segment %d", l0ID)
			}
		}
		l0Inputs = append(l0Inputs, &pkindexpb.L0DeltaInput{
			SegmentId:    info.GetID(),
			PartitionId:  info.GetPartitionID(),
			ManifestPath: info.GetManifestPath(),
			Deltalogs:    info.GetDeltalogs(),
		})
	}

	cfg := r.c.config()
	return &pkindexpb.PKScanSortRequest{
		TaskId:             r.attemptTaskID,
		RunId:              r.runID,
		JobId:              job.GetJobId(),
		Mode:               job.GetMode(),
		CollectionId:       job.GetCollectionId(),
		IndexId:            job.GetIndexId(),
		Vchannel:           r.vchannel,
		Schema:             projectedSchema,
		CutTimestamp:       vcState.GetCutTimestamp(),
		Segments:           segments,
		L0Segments:         l0Inputs,
		StagingSstBasePath: vcState.GetStagingSstBasePath(),
		OutputSstId:        scanMeta.GetOutputSstId(),
		AnchorSampleBytes:  cfg.AnchorSampleBytes,
		AnchorMaxBytes:     cfg.AnchorMaxBytes,
		StorageConfig:      compaction.CreateStorageConfig(),
		CipherContext:      cipherCtx,
	}, nil
}

func buildProjectedSchema(schema *schemapb.CollectionSchema) (*schemapb.CollectionSchema, error) {
	pkField, err := typeutil.GetPrimaryFieldSchema(schema)
	if err != nil {
		return nil, merr.WrapErrDataIntegrity(err, "resolve primary key field for schema %s", schema.GetName())
	}
	ttlFieldName, _ := funcutil.TryGetAttrByKeyFromRepeatedKV(common.CollectionTTLFieldKey, schema.GetProperties())
	cloned := proto.CloneOf(schema)
	projected := make([]*schemapb.FieldSchema, 0, 4)
	for _, f := range cloned.GetFields() {
		id := f.GetFieldID()
		if id == common.RowIDField || id == common.TimeStampField || id == pkField.GetFieldID() ||
			(ttlFieldName != "" && f.GetName() == ttlFieldName) {
			projected = append(projected, f)
		}
	}
	cloned.Fields = projected
	cloned.StructArrayFields = nil
	cloned.Functions = nil
	return cloned, nil
}

func (r *attemptRunner) collectCoarseSSTs() []*pkindexpb.SSTRef {
	tasks := r.c.meta.ListTasks(r.jobID, r.vchannel)
	var scans []*pkindexpb.PKTaskMeta
	for _, t := range tasks {
		if t.GetKind() == pkindexpb.PKTaskKind_PK_TASK_KIND_SCAN_SORT &&
			t.GetState() == pkindexpb.PKTaskState_PK_TASK_STATE_FINISHED {
			scans = append(scans, t)
		}
	}
	slices.SortFunc(scans, func(a, b *pkindexpb.PKTaskMeta) int {
		return cmp.Compare(a.GetScanSort().GetBatchIndex(), b.GetScanSort().GetBatchIndex())
	})
	out := make([]*pkindexpb.SSTRef, 0, len(scans))
	for _, t := range scans {
		if ref := t.GetScanSort().GetCoarseSst(); ref != nil && ref.GetNumEntries() > 0 && ref.GetSize() > 0 {
			out = append(out, proto.CloneOf(ref))
		}
	}
	return out
}

func (r *attemptRunner) buildPlanSplitRequest(
	job *pkindexpb.PKUniqueJobMeta,
	tm *pkindexpb.PKTaskMeta,
	cipherCtx *pkindexpb.CipherContext,
) (*pkindexpb.PKPlanSplitRequest, error) {
	vcState := job.GetVchannels()[r.vchannel]
	if vcState == nil {
		return nil, merr.WrapErrDataIntegrityMsg("missing vchannel state %s for job %d", r.vchannel, job.GetJobId())
	}
	return &pkindexpb.PKPlanSplitRequest{
		TaskId:             r.attemptTaskID,
		JobId:              job.GetJobId(),
		Mode:               job.GetMode(),
		CollectionId:       job.GetCollectionId(),
		Vchannel:           r.vchannel,
		StagingSstBasePath: vcState.GetStagingSstBasePath(),
		CoarseSsts:         r.collectCoarseSSTs(),
		TargetReducers:     tm.GetPlanSplit().GetTargetReducers(),
		StorageConfig:      compaction.CreateStorageConfig(),
		CipherContext:      cipherCtx,
	}, nil
}

func (r *attemptRunner) buildRangeMergeRequest(
	job *pkindexpb.PKUniqueJobMeta,
	tm *pkindexpb.PKTaskMeta,
	cipherCtx *pkindexpb.CipherContext,
) (*pkindexpb.PKRangeMergeRequest, bool, error) {
	vcState := job.GetVchannels()[r.vchannel]
	if vcState == nil {
		return nil, false, merr.WrapErrDataIntegrityMsg("missing vchannel state %s for job %d", r.vchannel, job.GetJobId())
	}
	plan := r.c.getSplitPlan(job.GetJobId(), r.vchannel)
	if plan == nil {
		return nil, true, nil
	}
	rmMeta := tm.GetRangeMerge()
	idx := int(rmMeta.GetReducerIndex())
	if idx < 0 || idx >= int(plan.EffectiveReducers) {
		return nil, false, merr.WrapErrDataIntegrityMsg("reducer index %d out of bounds for effective_reducers=%d on %s",
			idx, plan.EffectiveReducers, r.vchannel)
	}
	var rangeStart, rangeEnd []byte
	if idx > 0 {
		rangeStart = slices.Clone(plan.SplitKeys[idx-1])
	}
	if idx < len(plan.SplitKeys) {
		rangeEnd = slices.Clone(plan.SplitKeys[idx])
	}

	allCoarse := r.collectCoarseSSTs()
	overlapping := make([]*pkindexpb.SSTRef, 0, len(allCoarse))
	for _, ref := range allCoarse {
		if len(rangeStart) > 0 && sst.Comparer.Compare(ref.GetMaxKey(), rangeStart) < 0 {
			continue
		}
		if len(rangeEnd) > 0 && sst.Comparer.Compare(ref.GetMinKey(), rangeEnd) >= 0 {
			continue
		}
		overlapping = append(overlapping, ref)
	}

	cfg := r.c.config()
	return &pkindexpb.PKRangeMergeRequest{
		TaskId:             r.attemptTaskID,
		RunId:              r.runID,
		JobId:              job.GetJobId(),
		Mode:               job.GetMode(),
		CollectionId:       job.GetCollectionId(),
		IndexId:            job.GetIndexId(),
		Vchannel:           r.vchannel,
		StagingSstBasePath: vcState.GetStagingSstBasePath(),
		CoarseSsts:         overlapping,
		RangeStart:         rangeStart,
		RangeEnd:           rangeEnd,
		SstBasePath:        pkindex.SSTBasePath(r.c.deps.RootPath, job.GetCollectionId(), job.GetIndexId(), r.vchannel),
		SortedRunId:        1,
		OutputIdBegin:      rmMeta.GetOutputIdBegin(),
		OutputIdEnd:        rmMeta.GetOutputIdEnd(),
		TargetFileSize:     cfg.TargetFileSize,
		StorageConfig:      compaction.CreateStorageConfig(),
		CipherContext:      cipherCtx,
	}, false, nil
}

// QueryTaskOnWorker implements task.Task by executing QueryTaskForPublication
// synchronously when invoked directly outside PublishingTask scheduling.
func (r *attemptRunner) QueryTaskOnWorker(cluster session.Cluster) {
	if publish := r.QueryTaskForPublication(cluster); publish != nil {
		publish()
	}
}

// QueryTaskForPublication polls worker status on the check pool and offloads
// etcd persistence + rotation into GlobalScheduler's bounded publish pool.
func (r *attemptRunner) QueryTaskForPublication(cluster session.Cluster) func() {
	ctx := r.c.ctx
	job := r.c.meta.GetJob(r.jobID)
	if job == nil || IsTerminalJobState(job.GetState()) {
		return func() {
			r.setState(taskcommon.None)
		}
	}
	nodeID := r.getNodeID()
	if nodeID == task.NullNodeID {
		return func() {
			r.rotateAttempt(ctx, cluster, nodeID, false, false)
		}
	}

	var (
		scanRes  *pkindexpb.PKScanSortResult
		splitRes *pkindexpb.PKPlanSplitResult
		mergeRes *pkindexpb.PKRangeMergeResult
		state    taskcommon.State
		reason   string
		err      error
	)
	switch r.kind {
	case pkindexpb.PKTaskKind_PK_TASK_KIND_SCAN_SORT:
		scanRes, state, reason, err = cluster.QueryPKScanSort(nodeID, r.attemptTaskID)
	case pkindexpb.PKTaskKind_PK_TASK_KIND_PLAN_SPLIT:
		splitRes, state, reason, err = cluster.QueryPKPlanSplit(nodeID, r.attemptTaskID)
	case pkindexpb.PKTaskKind_PK_TASK_KIND_RANGE_MERGE:
		mergeRes, state, reason, err = cluster.QueryPKRangeMerge(nodeID, r.attemptTaskID)
	default:
		return func() {
			r.persistTerminalFailure(ctx, merr.Code(merr.ErrServiceInternal), "unsupported pk unique task kind")
		}
	}

	if err != nil {
		if errors.Is(err, merr.ErrNodeNotFound) {
			mlog.Warn(ctx, "pk unique worker node is gone; rotating attempt_task_id",
				r.logFields(mlog.FieldNodeID(nodeID), mlog.Err(err))...)
			return func() {
				r.rotateAttempt(ctx, cluster, nodeID, false, false)
			}
		}
		r.mu.Lock()
		r.consecutiveQueryErrs++
		errCount := r.consecutiveQueryErrs
		r.mu.Unlock()
		if errCount >= maxConsecutiveQueryErrs {
			mlog.Warn(ctx, "pk unique query exceeded consecutive error cap; rotating attempt_task_id",
				r.logFields(mlog.FieldNodeID(nodeID), mlog.Int("errors", errCount), mlog.Err(err))...)
			return func() {
				r.rotateAttempt(ctx, cluster, nodeID, true, false)
			}
		}
		mlog.Warn(ctx, "pk unique query failed transiently; will poll again",
			r.logFields(mlog.FieldNodeID(nodeID), mlog.Int("errors", errCount), mlog.Err(err))...)
		return nil
	}

	r.mu.Lock()
	r.consecutiveQueryErrs = 0
	r.mu.Unlock()

	switch state {
	case taskcommon.Init, taskcommon.InProgress:
		var processed int64
		switch r.kind {
		case pkindexpb.PKTaskKind_PK_TASK_KIND_SCAN_SORT:
			processed = scanRes.GetEntriesProcessed()
		case pkindexpb.PKTaskKind_PK_TASK_KIND_RANGE_MERGE:
			processed = mergeRes.GetEntriesProcessed()
		}
		r.mu.Lock()
		r.processed = processed
		r.mu.Unlock()
		return nil

	case taskcommon.None, taskcommon.Retry:
		mlog.Warn(ctx, "pk unique task returned retry/none; rotating attempt_task_id",
			r.logFields(mlog.FieldNodeID(nodeID), mlog.String("workerState", state.String()), mlog.String("reason", reason))...)
		return func() {
			r.rotateAttempt(ctx, cluster, nodeID, state == taskcommon.Retry, false)
		}

	case taskcommon.Finished:
		return func() {
			r.publishFinished(ctx, cluster, nodeID, scanRes, splitRes, mergeRes)
		}

	case taskcommon.Failed:
		return func() {
			r.publishFailed(ctx, cluster, nodeID, reason, scanRes, splitRes, mergeRes)
		}

	default:
		return nil
	}
}

func (r *attemptRunner) publishFinished(
	ctx context.Context,
	cluster session.Cluster,
	nodeID int64,
	scanRes *pkindexpb.PKScanSortResult,
	splitRes *pkindexpb.PKPlanSplitResult,
	mergeRes *pkindexpb.PKRangeMergeResult,
) {
	tm := r.c.meta.GetTask(r.jobID, r.logicalID)
	if tm == nil || tm.GetAttemptTaskId() != r.attemptTaskID || IsTerminalTaskState(tm.GetState()) {
		r.setState(taskcommon.None)
		return
	}

	switch r.kind {
	case pkindexpb.PKTaskKind_PK_TASK_KIND_SCAN_SORT:
		if scanRes == nil {
			r.rotateAttempt(ctx, cluster, nodeID, true, false)
			return
		}
		if coarse := scanRes.GetCoarseSst(); coarse != nil && coarse.GetId() != tm.GetScanSort().GetOutputSstId() {
			mlog.Warn(ctx, "stale PKScanSort result output_sst_id mismatch; rotating attempt",
				r.logFields(mlog.Int64("gotSSTID", coarse.GetId()), mlog.Int64("wantSSTID", tm.GetScanSort().GetOutputSstId()))...)
			r.rotateAttempt(ctx, cluster, nodeID, true, false)
			return
		}
		tm.GetScanSort().CoarseSst = proto.CloneOf(scanRes.GetCoarseSst())
		tm.GetScanSort().LiveRowsPerSeg = scanRes.GetLiveRowsPerSeg()
		tm.GetScanSort().EntriesProcessed = scanRes.GetEntriesProcessed()

	case pkindexpb.PKTaskKind_PK_TASK_KIND_PLAN_SPLIT:
		if splitRes == nil {
			r.rotateAttempt(ctx, cluster, nodeID, true, false)
			return
		}
		rEff := splitRes.GetEffectiveReducers()
		keys := splitRes.GetSplitKeys()
		if rEff < 1 || len(keys) != int(rEff)-1 {
			r.persistTerminalFailure(ctx, merr.Code(merr.ErrDataIntegrity), "invalid PKPlanSplit result reducer/split_keys count")
			return
		}
		for i := range keys {
			if len(keys[i]) == 0 {
				r.persistTerminalFailure(ctx, merr.Code(merr.ErrDataIntegrity), "PKPlanSplit split_keys contains empty key")
				return
			}
			if i > 0 && sst.Comparer.Compare(keys[i-1], keys[i]) >= 0 {
				r.persistTerminalFailure(ctx, merr.Code(merr.ErrDataIntegrity), "PKPlanSplit split_keys are not strictly ascending")
				return
			}
		}
		r.c.putSplitPlan(r.jobID, r.vchannel, keys, rEff)
		tm.GetPlanSplit().EffectiveReducers = rEff

	case pkindexpb.PKTaskKind_PK_TASK_KIND_RANGE_MERGE:
		if mergeRes == nil {
			r.rotateAttempt(ctx, cluster, nodeID, true, false)
			return
		}
		begin := tm.GetRangeMerge().GetOutputIdBegin()
		end := tm.GetRangeMerge().GetOutputIdEnd()
		for _, out := range mergeRes.GetRBaseOutputs() {
			if out.GetSortedRunId() != 1 || out.GetId() < begin || out.GetId() >= end {
				mlog.Warn(ctx, "stale or invalid PKRangeMerge output ID; rotating attempt",
					r.logFields(mlog.Int64("outputID", out.GetId()), mlog.Int64("begin", begin), mlog.Int64("end", end))...)
				r.rotateAttempt(ctx, cluster, nodeID, true, false)
				return
			}
		}
		if err := validateRBaseOutputs(r.vchannel, mergeRes.GetRBaseOutputs()); err != nil {
			r.persistTerminalFailure(ctx, merr.Code(err), err.Error())
			return
		}
		tm.GetRangeMerge().Result = proto.CloneOf(mergeRes)
	}

	tm.State = pkindexpb.PKTaskState_PK_TASK_STATE_FINISHED
	tm.FailReason = ""
	tm.FailCode = 0
	tm.Retriable = false
	if err := r.c.meta.SaveTasks(ctx, tm); err != nil {
		// Leave local state InProgress so worker keeps result until next poll retries persistence.
		mlog.Warn(ctx, "failed to persist finished pk unique task; will retry on next poll",
			r.logFields(mlog.Err(err))...)
		return
	}
	r.c.resetTaskRetry(r.jobID, r.logicalID)
	r.setState(taskcommon.Finished)
	r.c.Notify(r.jobID)
}

func (r *attemptRunner) publishFailed(
	ctx context.Context,
	cluster session.Cluster,
	nodeID int64,
	reason string,
	scanRes *pkindexpb.PKScanSortResult,
	splitRes *pkindexpb.PKPlanSplitResult,
	mergeRes *pkindexpb.PKRangeMergeResult,
) {
	var (
		hasPayload bool
		retriable  bool
		status     *commonpb.Status
	)
	switch r.kind {
	case pkindexpb.PKTaskKind_PK_TASK_KIND_SCAN_SORT:
		if scanRes != nil {
			hasPayload = true
			retriable = scanRes.GetRetriable()
			status = scanRes.GetStatus()
		}
	case pkindexpb.PKTaskKind_PK_TASK_KIND_PLAN_SPLIT:
		if splitRes != nil {
			hasPayload = true
			retriable = splitRes.GetRetriable()
			status = splitRes.GetStatus()
		}
	case pkindexpb.PKTaskKind_PK_TASK_KIND_RANGE_MERGE:
		if mergeRes != nil {
			hasPayload = true
			retriable = mergeRes.GetRetriable()
			status = mergeRes.GetStatus()
		}
	}

	// Hummer C3: after Hummer restarts on a Failed task, payload is empty.
	// Rotate attempt_task_id (capped at maxMissingPayloadRetries) to re-derive
	// the structured Status/Retriable result cleanly.
	if !hasPayload {
		retries := r.c.incMissingPayloadRetry(r.jobID, r.logicalID)
		if retries <= maxMissingPayloadRetries {
			mlog.Warn(ctx, "pk unique task failed without payload (Hummer restart); rotating attempt_task_id",
				r.logFields(mlog.FieldNodeID(nodeID), mlog.Int("missingPayloadRetry", retries), mlog.String("reason", reason))...)
			r.rotateAttempt(ctx, cluster, nodeID, true, false)
			return
		}
		if reason == "" {
			reason = "worker task failed without result payload after retries"
		}
		r.persistTerminalFailure(ctx, merr.Code(merr.ErrServiceInternal), reason)
		return
	}

	if retriable {
		mlog.Warn(ctx, "pk unique task reported retriable failure; rotating attempt_task_id",
			r.logFields(mlog.FieldNodeID(nodeID), mlog.String("reason", reason))...)
		r.rotateAttempt(ctx, cluster, nodeID, true, false)
		return
	}

	failCode := status.GetCode()
	if failCode == 0 {
		failCode = merr.Code(merr.ErrServiceInternal)
	}
	failReason := status.GetReason()
	if failReason == "" {
		failReason = reason
	}
	if failReason == "" {
		failReason = "pk unique task failed"
	}
	r.persistTerminalFailure(ctx, failCode, failReason)
}

func (r *attemptRunner) persistTerminalFailure(ctx context.Context, failCode int32, failReason string) {
	tm := r.c.meta.GetTask(r.jobID, r.logicalID)
	if tm == nil || tm.GetAttemptTaskId() != r.attemptTaskID || IsTerminalTaskState(tm.GetState()) {
		r.setState(taskcommon.None)
		return
	}
	tm.State = pkindexpb.PKTaskState_PK_TASK_STATE_FAILED
	tm.FailCode = failCode
	tm.FailReason = failReason
	tm.Retriable = false
	if err := r.c.meta.SaveTasks(ctx, tm); err != nil {
		mlog.Warn(ctx, "failed to persist terminal failure for pk unique task; will retry",
			r.logFields(mlog.Int32("failCode", failCode), mlog.Err(err))...)
		return
	}
	r.setState(taskcommon.Failed)
	r.c.Notify(r.jobID)
}

// rotateAttempt drops the old attempt best-effort, allocates a new
// attempt_task_id (plus fresh output SST IDs), persists INIT, sets local state
// to taskcommon.None so GlobalScheduler removes the old attempt, and wakes
// Controller to enqueue the new attempt_task_id.
//
// When forceRetire is true (e.g. CreateTask RPC already went out and failed),
// the old attempt always exits GlobalScheduler via taskcommon.None and marks
// mustRotate if persistence failed, guaranteeing an attempt_task_id is never
// reused on Hummer.
func (r *attemptRunner) rotateAttempt(ctx context.Context, cluster session.Cluster, nodeID int64, dropBestEffort, forceRetire bool) {
	if dropBestEffort && nodeID != task.NullNodeID {
		r.dropOnNode(cluster, nodeID)
	}

	tm := r.c.meta.GetTask(r.jobID, r.logicalID)
	if tm == nil || tm.GetAttemptTaskId() != r.attemptTaskID || IsTerminalTaskState(tm.GetState()) {
		r.setState(taskcommon.None)
		return
	}

	if _, err := r.c.rotateTaskAttemptMeta(ctx, tm); err != nil {
		mlog.Warn(ctx, "failed to persist rotated attempt_task_id",
			r.logFields(mlog.Bool("forceRetire", forceRetire), mlog.Err(err))...)
		if forceRetire {
			r.c.markMustRotate(r.jobID, r.logicalID)
			r.setState(taskcommon.None)
			r.c.Notify(r.jobID)
		}
		return
	}

	r.c.recordLogicalRetry(r.jobID, r.logicalID)
	r.setState(taskcommon.None)
	r.c.Notify(r.jobID)
}

func (r *attemptRunner) dropOnNode(cluster session.Cluster, nodeID int64) {
	var err error
	switch r.kind {
	case pkindexpb.PKTaskKind_PK_TASK_KIND_SCAN_SORT:
		err = cluster.DropPKScanSort(nodeID, r.attemptTaskID)
	case pkindexpb.PKTaskKind_PK_TASK_KIND_PLAN_SPLIT:
		err = cluster.DropPKPlanSplit(nodeID, r.attemptTaskID)
	case pkindexpb.PKTaskKind_PK_TASK_KIND_RANGE_MERGE:
		err = cluster.DropPKRangeMerge(nodeID, r.attemptTaskID)
	}
	if err != nil {
		mlog.Warn(r.c.ctx, "best-effort drop of pk unique task failed",
			r.logFields(mlog.FieldNodeID(nodeID), mlog.Err(err))...)
	}
}

// DropTaskOnWorker removes this attempt from its worker node.
func (r *attemptRunner) DropTaskOnWorker(cluster session.Cluster) {
	nodeID := r.getNodeID()
	if nodeID == task.NullNodeID {
		return
	}
	r.dropOnNode(cluster, nodeID)
	r.mu.Lock()
	r.nodeID = task.NullNodeID
	r.mu.Unlock()
}
