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

package compaction

import (
	"context"
	"maps"
	"math"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/analyze"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	globalTask "github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/datacoord/taskresource"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

var _ globalTask.Task = (*clusterRefreshTask)(nil)

type clusterRefreshTerminalCallback func(
	task *clusterRefreshTask,
	published *clusteringpb.ClusterSnapshotRef,
	succeeded bool,
)

// clusterRefreshTask is a standalone GlobalScheduler task (taskcommon.ClusterStatsRefresh)
// executing 4-step ClusterStatsRefresh without persisting an AnalyzeTask row in Etcd.
// Crash recovery relies solely on the durable SealedDeltaBatchProto in ClusterDeltaLedger.
//
// It holds a DataViewRef lease from creation until terminal completion or abort (released
// via sync.Once) and resolves L2 segment binlogs via mt.GetSegment(segID) (never GetHealthySegment),
// decoupling Refresh completely from concurrent business compaction / Segment Drop.
type clusterRefreshTask struct {
	mu sync.Mutex

	taskID            int64
	version           int64
	nodeID            int64
	state             indexpb.JobState
	failReason        string
	aborted           bool
	creating          bool
	scope             *clusteringpb.ClusterScope
	expectedSnapshot  *clusteringpb.ClusterSnapshotRef
	candidateSnapshot *clusteringpb.ClusterSnapshotRef
	sealedBatch       *clusteringpb.SealedDeltaBatchProto
	splitGroupIDBegin int64

	lease       dataview.DataViewRef
	releaseOnce sync.Once

	mt           *meta.Meta
	times        *taskcommon.Times
	resource     taskresource.Cache
	onTerminal   clusterRefreshTerminalCallback
	terminalOnce sync.Once
}

func newClusterRefreshTask(
	taskID int64,
	splitGroupIDBegin int64,
	scope *clusteringpb.ClusterScope,
	expectedSnapshot *clusteringpb.ClusterSnapshotRef,
	candidateSnapshot *clusteringpb.ClusterSnapshotRef,
	sealedBatch *clusteringpb.SealedDeltaBatchProto,
	lease dataview.DataViewRef,
	mt *meta.Meta,
	onTerminal clusterRefreshTerminalCallback,
) *clusterRefreshTask {
	return &clusterRefreshTask{
		taskID:            taskID,
		splitGroupIDBegin: splitGroupIDBegin,
		state:             indexpb.JobState_JobStateInit,
		scope:             proto.Clone(scope).(*clusteringpb.ClusterScope),
		expectedSnapshot:  proto.Clone(expectedSnapshot).(*clusteringpb.ClusterSnapshotRef),
		candidateSnapshot: proto.Clone(candidateSnapshot).(*clusteringpb.ClusterSnapshotRef),
		sealedBatch:       proto.Clone(sealedBatch).(*clusteringpb.SealedDeltaBatchProto),
		lease:             lease,
		mt:                mt,
		times:             taskcommon.NewTimes(),
		onTerminal:        onTerminal,
	}
}

func (t *clusterRefreshTask) releaseLease() {
	t.releaseOnce.Do(func() {
		if t.lease != nil {
			t.lease.Deref()
		}
	})
}

func (t *clusterRefreshTask) finishTerminal(state indexpb.JobState, reason string, published *clusteringpb.ClusterSnapshotRef, succeeded bool) {
	t.mu.Lock()
	t.state = state
	t.failReason = reason
	t.mu.Unlock()

	t.releaseLease()
	t.terminalOnce.Do(func() {
		if t.onTerminal != nil {
			t.onTerminal(t, published, succeeded)
		}
	})
}

func (t *clusterRefreshTask) markAborted() {
	t.mu.Lock()
	t.aborted = true
	t.state = indexpb.JobState_JobStateNone
	t.failReason = "cluster refresh task aborted"
	deferRelease := t.creating || t.nodeID > 0
	t.mu.Unlock()

	if !deferRelease {
		t.releaseLease()
	}
	t.terminalOnce.Do(func() {
		if t.onTerminal != nil {
			t.onTerminal(t, nil, false)
		}
	})
}

func (t *clusterRefreshTask) releaseLeaseIfNotCreating() {
	t.mu.Lock()
	creating := t.creating
	t.mu.Unlock()
	if !creating {
		t.releaseLease()
	}
}

func (t *clusterRefreshTask) snapshotRefs() (expected, candidate *clusteringpb.ClusterSnapshotRef) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.expectedSnapshot != nil {
		expected = proto.Clone(t.expectedSnapshot).(*clusteringpb.ClusterSnapshotRef)
	}
	if t.candidateSnapshot != nil {
		candidate = proto.Clone(t.candidateSnapshot).(*clusteringpb.ClusterSnapshotRef)
	}
	return expected, candidate
}

func (t *clusterRefreshTask) GetTaskID() int64 {
	return t.taskID
}

func (t *clusterRefreshTask) GetTaskType() taskcommon.Type {
	return taskcommon.ClusterStatsRefresh
}

func (t *clusterRefreshTask) GetTaskState() taskcommon.State {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.state
}

func (t *clusterRefreshTask) GetTaskSlot() int64 {
	return Params.DataCoordCfg.AnalyzeTaskSlotUsage.GetAsInt64()
}

func (t *clusterRefreshTask) GetTaskResource() taskcommon.Resource {
	return t.resource.Get(func() (taskcommon.Resource, bool) {
		var (
			segBytes     int64
			numCentroids int64
			dim          int64
		)
		cacheable := true
		expected, _ := t.snapshotRefs()
		if t.mt != nil {
			coll := t.mt.GetCollection(t.scope.GetCollectionId())
			if coll != nil {
				segBytes = analyze.ResolveExpectedSegmentSize(t.mt, coll.ID, coll.Schema)
				for _, f := range coll.Schema.GetFields() {
					if f.GetFieldID() == t.scope.GetFieldId() {
						for _, kv := range f.GetTypeParams() {
							if kv.GetKey() == common.DimKey {
								if parsed, err := strconv.ParseInt(kv.GetValue(), 10, 64); err == nil && parsed > 0 {
									dim = parsed
								}
							}
						}
						break
					}
				}
			}
			if expected != nil && expected.GetPath() != "" {
				loadCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				snap, err := t.mt.LoadClusterStatsSnapshot(loadCtx, expected.GetPath(), expected)
				cancel()
				if err == nil && snap != nil {
					if vec := snap.Metadata().GetVector(); vec != nil {
						if vec.GetDim() > 0 {
							dim = vec.GetDim()
						}
						numCentroids = int64(vec.GetNumCentroids())
					}
					if numCentroids <= 0 {
						if topo := snap.Topology(); topo != nil {
							numCentroids = int64(len(topo.ClusterIDs))
						}
					}
				} else if t.mt.ChunkManager != nil {
					// Transient snapshot read failure: fall back to live-row upper bound for this poll without caching.
					cacheable = false
					if dim > 0 {
						segs := t.mt.SelectSegments(context.Background(), meta.WithCollection(t.scope.GetCollectionId()), meta.SegmentFilterFunc(func(s *meta.SegmentInfo) bool {
							return s != nil && s.GetPartitionID() == t.scope.GetPartitionId() &&
								s.GetInsertChannel() == t.scope.GetChannel() && s.GetNumOfRows() > 0 &&
								s.GetState() != commonpb.SegmentState_Dropped
						}))
						var scopeRows int64
						for _, s := range segs {
							scopeRows += s.GetNumOfRows()
						}
						minC := max(int64(1), Params.DataCoordCfg.ClusterIndexVectorMinCentroids.GetAsInt64())
						maxC := max(minC, Params.DataCoordCfg.ClusterIndexVectorMaxCentroids.GetAsInt64())
						exp := Params.DataCoordCfg.ClusterIndexVectorCentroidGrowthExponent.GetAsFloat()
						est := int64(math.Ceil(float64(minC) * math.Pow(max(1.0, float64(scopeRows)/1_000_000.0), exp)))
						numCentroids = min(maxC, max(minC, est))
					}
				}
			}
		}
		return taskresource.ClusterStatsRefresh(segBytes, numCentroids, dim), cacheable
	})
}

func (t *clusterRefreshTask) SetTaskTime(timeType taskcommon.TimeType, ts time.Time) {
	t.times.SetTaskTime(timeType, ts)
}

func (t *clusterRefreshTask) GetTaskTime(timeType taskcommon.TimeType) time.Time {
	return timeType.GetTaskTime(t.times)
}

func (t *clusterRefreshTask) GetTaskVersion() int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.version
}

func (t *clusterRefreshTask) CreateTaskOnWorker(nodeID int64, cluster session.Cluster, resource taskcommon.Resource) {
	ctx := context.TODO()
	log := mlog.With(mlog.FieldTaskID(t.taskID))

	t.mu.Lock()
	if t.aborted {
		t.state = indexpb.JobState_JobStateNone
		t.mu.Unlock()
		t.releaseLease()
		return
	}
	if t.state != indexpb.JobState_JobStateInit && t.state != indexpb.JobState_JobStateRetry {
		t.mu.Unlock()
		return
	}
	t.creating = true
	t.mu.Unlock()

	finishCreateWithoutWorker := func(terminal bool, reason string) {
		t.mu.Lock()
		t.creating = false
		aborted := t.aborted
		if aborted {
			t.nodeID = 0
			t.state = indexpb.JobState_JobStateNone
		} else if !terminal {
			t.nodeID = 0
		}
		t.mu.Unlock()
		if aborted {
			t.releaseLease()
		} else if terminal {
			t.finishTerminal(indexpb.JobState_JobStateNone, reason, nil, false)
		}
	}

	if t.mt == nil || !t.mt.ClusterScopeLive(t.scope) {
		log.Info(ctx, "cluster scope no longer live before ClusterStatsRefresh dispatch; retiring")
		finishCreateWithoutWorker(true, "cluster scope no longer live")
		return
	}
	coll := t.mt.GetCollection(t.scope.GetCollectionId())
	if coll == nil || coll.Schema == nil {
		log.Info(ctx, "collection missing before ClusterStatsRefresh dispatch; retiring")
		finishCreateWithoutWorker(true, "collection missing")
		return
	}
	schema := coll.Schema

	// Resolve L2 segments from the pinned DataViewRef lease via mt.GetSegment (NOT GetHealthySegment)
	// so concurrent compaction / Segment Drop never invalidates or 404s Refresh's leased S3 files.
	groupSegments := make(map[int64]*workerpb.GroupSegmentSampleRefs)
	var l2Segs []*meta.SegmentInfo
	if t.lease != nil && t.lease.DataView() != nil {
		part := dataview.ClusterPartition(t.lease.DataView(), t.scope)
		if part != nil {
			for _, segID := range part.GetSegmentIds() {
				info := t.mt.GetSegment(ctx, segID)
				if info == nil || info.GetNumOfRows() <= 0 {
					continue
				}
				if clusterutil.MixLevel(info.GetLevel()) != datapb.SegmentLevel_L2 || info.GetClusterGroupId() <= 0 {
					continue
				}
				l2Segs = append(l2Segs, info)
				gid := info.GetClusterGroupId()
				refs := groupSegments[gid]
				if refs == nil {
					refs = &workerpb.GroupSegmentSampleRefs{}
					groupSegments[gid] = refs
				}
				refs.Segments = append(refs.Segments, analyze.BuildCompactionSegmentBinlogs(info))
			}
		}
	}

	expectedSegSize := analyze.ResolveExpectedSegmentSize(t.mt, coll.ID, schema)
	maxRowsCap := max(Params.DataCoordCfg.SegmentMaxRows.GetAsInt64(), int64(0))
	maxSegRows, _ := analyze.EstimateClusterSegmentRows(l2Segs, schema, expectedSegSize, maxRowsCap)

	t.mu.Lock()
	if t.aborted {
		t.creating = false
		t.nodeID = 0
		t.state = indexpb.JobState_JobStateNone
		t.mu.Unlock()
		t.releaseLease()
		return
	}
	t.version++
	t.nodeID = nodeID
	attemptVersion := t.version
	if attemptVersion > 1 && t.candidateSnapshot != nil {
		// Rotate attempt UUID on retry while preserving <analyze_version> and <version>.
		if rotated, ok := metautil.RotateClusterStatsSnapshotAttemptPath(t.candidateSnapshot); ok {
			t.candidateSnapshot.Path = rotated
		}
	}
	expectedSnap := proto.Clone(t.expectedSnapshot).(*clusteringpb.ClusterSnapshotRef)
	candidateSnap := proto.Clone(t.candidateSnapshot).(*clusteringpb.ClusterSnapshotRef)
	sealed := proto.Clone(t.sealedBatch).(*clusteringpb.SealedDeltaBatchProto)
	t.mu.Unlock()

	var ttlSeconds int64
	if ttlDur, ttlErr := common.GetCollectionTTL(coll.Properties); ttlErr == nil && ttlDur > 0 {
		ttlSeconds = int64(ttlDur / time.Second)
	}

	expectedVer := expectedSnap.GetVersion()
	clusterStatsVer := sealed.GetClusterStatsVersion()
	if clusterStatsVer <= 0 {
		clusterStatsVer = expectedVer
	}
	minInflightVer := sealed.GetMinInflightVersion()
	if minInflightVer <= 0 {
		minInflightVer = max(int64(1), expectedVer)
	}
	splitMult := Params.DataCoordCfg.ClusterIndexGroupSplitSizeMultiplier.GetAsFloat()
	if splitMult <= 0 || math.IsNaN(splitMult) {
		splitMult = 1.0
	}

	req := &workerpb.ClusterRefreshRequest{
		ClusterID:                Params.CommonCfg.ClusterPrefix.GetValue(),
		TaskId:                   t.taskID,
		Version:                  attemptVersion,
		TaskSlot:                 t.GetTaskSlot(),
		StorageConfig:            meta.CreateStorageConfig(),
		CollectionTtlSeconds:     ttlSeconds,
		Schema:                   schema,
		ClusterStatsVersion:      clusterStatsVer,
		MinInflightVersion:       minInflightVer,
		ExpectedSnapshot:         expectedSnap,
		CandidateSnapshot:        candidateSnap,
		SealedDeltaLogIds:        slices.Clone(sealed.GetDeltaLogIds()),
		SealedGroupDeltas:        maps.Clone(sealed.GetSealedGroupDeltas()),
		SealedNullDeltas:         maps.Clone(sealed.GetSealedNullDeltas()),
		MaxSegmentRows:           maxSegRows,
		GroupSplitSizeMultiplier: splitMult,
		MaxActiveGroups:          analyze.ClampMaxActiveGroups(),
		SplitGroupIdBegin:        t.splitGroupIDBegin,
		GroupSegments:            groupSegments,
	}
	if wrapErr := meta.WrapPluginContext(coll.ID, schema.GetProperties(), req); wrapErr != nil {
		log.Warn(ctx, "failed to prepare ClusterStatsRefresh plugin context", mlog.Err(wrapErr))
		finishCreateWithoutWorker(false, "")
		return
	}

	if err := cluster.CreateClusterRefresh(nodeID, req, coll.ID, resource); err != nil {
		log.Warn(ctx, "assign ClusterStatsRefresh task to worker failed", mlog.FieldNodeID(nodeID), mlog.Err(err))
		_ = cluster.DropClusterRefresh(nodeID, t.taskID)
		finishCreateWithoutWorker(false, "")
		return
	}

	t.mu.Lock()
	t.creating = false
	if t.aborted {
		t.state = indexpb.JobState_JobStateNone
		t.nodeID = 0
		t.mu.Unlock()
		if dropErr := cluster.DropClusterRefresh(nodeID, t.taskID); dropErr != nil && !errors.Is(dropErr, merr.ErrNodeNotFound) {
			log.Warn(ctx, "failed to drop aborted ClusterStatsRefresh task on worker after create race",
				mlog.FieldNodeID(nodeID), mlog.Err(dropErr))
		}
		t.releaseLease()
		return
	}
	t.state = indexpb.JobState_JobStateInProgress
	t.mu.Unlock()
	log.Info(ctx, "ClusterStatsRefresh task assigned to worker",
		mlog.FieldNodeID(nodeID),
		mlog.Int64("attemptVersion", attemptVersion),
		mlog.String("candidatePath", candidateSnap.GetPath()))
}

func (t *clusterRefreshTask) dropAndResetOnWorker(cluster session.Cluster, nodeID int64, reason string) {
	if err := cluster.DropClusterRefresh(nodeID, t.taskID); err != nil && !errors.Is(err, merr.ErrNodeNotFound) {
		mlog.Warn(context.TODO(), "failed to drop ClusterStatsRefresh on worker before retry",
			mlog.FieldTaskID(t.taskID), mlog.FieldNodeID(nodeID), mlog.Err(err))
		return
	}
	t.mu.Lock()
	if !t.aborted {
		t.state = indexpb.JobState_JobStateInit
		t.failReason = reason
	}
	t.mu.Unlock()
}

func (t *clusterRefreshTask) QueryTaskOnWorker(cluster session.Cluster) {
	ctx := context.TODO()

	t.mu.Lock()
	if t.aborted {
		t.state = indexpb.JobState_JobStateNone
		t.mu.Unlock()
		t.releaseLease()
		return
	}
	nodeID := t.nodeID
	attemptVersion := t.version
	expectedSnap := proto.Clone(t.expectedSnapshot).(*clusteringpb.ClusterSnapshotRef)
	candidateSnap := proto.Clone(t.candidateSnapshot).(*clusteringpb.ClusterSnapshotRef)
	t.mu.Unlock()

	log := mlog.With(mlog.FieldTaskID(t.taskID), mlog.FieldNodeID(nodeID))
	result, err := cluster.QueryClusterRefresh(nodeID, t.taskID)
	if err != nil {
		log.Warn(ctx, "query ClusterStatsRefresh result from worker failed", mlog.Err(err))
		t.dropAndResetOnWorker(cluster, nodeID, err.Error())
		return
	}
	if result.GetVersion() != 0 && attemptVersion != 0 && result.GetVersion() != attemptVersion {
		t.dropAndResetOnWorker(cluster, nodeID, "stale ClusterStatsRefresh worker attempt")
		return
	}

	switch result.GetState() {
	case indexpb.JobState_JobStateRetry, indexpb.JobState_JobStateNone:
		log.Info(ctx, "worker requested retry for ClusterStatsRefresh",
			mlog.String("state", result.GetState().String()),
			mlog.String("reason", result.GetFailReason()))
		t.dropAndResetOnWorker(cluster, nodeID, result.GetFailReason())

	case indexpb.JobState_JobStateFailed:
		log.Warn(ctx, "ClusterStatsRefresh failed on worker", mlog.String("reason", result.GetFailReason()))
		t.finishTerminal(indexpb.JobState_JobStateFailed, result.GetFailReason(), nil, false)

	case indexpb.JobState_JobStateFinished:
		t.publishFinishedResult(ctx, log, expectedSnap, candidateSnap, result)
	}
}

func (t *clusterRefreshTask) publishFinishedResult(
	ctx context.Context,
	log *mlog.Logger,
	expectedSnap *clusteringpb.ClusterSnapshotRef,
	candidateSnap *clusteringpb.ClusterSnapshotRef,
	result *workerpb.ClusterRefreshResult,
) {
	pub := result.GetPublishedSnapshot()
	if pub == nil {
		t.finishTerminal(indexpb.JobState_JobStateFailed, "ClusterStatsRefresh finished with nil published snapshot", nil, false)
		return
	}
	expectedVer := expectedSnap.GetVersion()
	candPath := candidateSnap.GetPath()
	if (candPath != "" && pub.GetPath() != candPath) || (expectedVer > 0 && pub.GetVersion() != expectedVer+1) {
		log.Warn(ctx, "ClusterStatsRefresh publish rejected due to attempt path or version mismatch",
			mlog.String("expectedPath", candPath),
			mlog.String("publishedPath", pub.GetPath()),
			mlog.Int64("expectedVer", expectedVer),
			mlog.Int64("publishedVer", pub.GetVersion()))
		t.finishTerminal(indexpb.JobState_JobStateFailed, "ClusterStatsRefresh attempt path or version mismatch", nil, false)
		return
	}
	if t.mt == nil || t.mt.DataViewManager == nil || !t.mt.ClusterScopeLive(t.scope) {
		log.Info(ctx, "ClusterStatsRefresh scope dropped before publish; retiring cleanly")
		t.finishTerminal(indexpb.JobState_JobStateFinished, "", nil, false)
		return
	}

	// Preserve global lock order (DataViewManager collection lock -> DeltaLedger scope lock)
	// while holding both locks across the single atomic Catalog.Update Etcd transaction.
	cutoverStart := time.Now()
	view, dvCommit, dvAbort, prepErr := t.mt.DataViewManager.PrepareClusterStatsSnapshot(ctx, expectedSnap, pub)
	if prepErr != nil {
		if !isPermanentClusterPublishError(prepErr) {
			log.Warn(ctx, "ClusterStatsRefresh PrepareClusterStatsSnapshot transient error; will retry on next poll",
				mlog.Err(prepErr))
			return
		}
		log.Info(ctx, "ClusterStatsRefresh CAS publish skipped (concurrent snapshot change or truncate)",
			mlog.Int64("expectedVer", expectedVer),
			mlog.Int64("publishedVer", pub.GetVersion()),
			mlog.Err(prepErr))
		t.finishTerminal(indexpb.JobState_JobStateFinished, "", nil, false)
		return
	}
	if view == nil {
		t.finishTerminal(indexpb.JobState_JobStateFinished, "", nil, false)
		return
	}

	unlockLedger := t.mt.DeltaLedger().LockScope(t.scope)
	ledgerCASAction, reclaimIDs, ledgerApply, ledgerErr := t.mt.DeltaLedger().PreparePublishRefreshAction(
		t.scope, pub.GetVersion(), expectedVer,
	)
	if ledgerErr != nil {
		unlockLedger()
		dvAbort()
		log.Info(ctx, "ClusterStatsRefresh ledger CAS preparation skipped",
			mlog.Int64("expectedVer", expectedVer),
			mlog.Int64("publishedVer", pub.GetVersion()),
			mlog.Err(ledgerErr))
		t.finishTerminal(indexpb.JobState_JobStateFinished, "", nil, false)
		return
	}

	if t.mt.Catalog != nil {
		if updErr := t.mt.Catalog.Update(ctx, metastore.SaveDataView(view), ledgerCASAction); updErr != nil {
			unlockLedger()
			dvAbort()
			alreadyLanded, conflicted := t.mt.ReconcilePersistedClusterPublish(ctx, t.scope, expectedSnap, pub, updErr)
			if alreadyLanded {
				metrics.ClusterRefreshCutoverLockDurationUs.WithLabelValues().Observe(float64(time.Since(cutoverStart).Microseconds()))
				t.recordRefreshPublishedAndCleanup(ctx, log, expectedVer, pub, result, reclaimIDs)
				return
			}
			if conflicted || isPermanentClusterPublishError(updErr) {
				log.Info(ctx, "ClusterStatsRefresh atomic Etcd CAS rejected; retiring", mlog.Err(updErr))
				t.finishTerminal(indexpb.JobState_JobStateFinished, "", nil, false)
				return
			}
			log.Warn(ctx, "ClusterStatsRefresh atomic Catalog.Update transient error; will retry on next poll",
				mlog.Err(updErr))
			return
		}
	}

	ledgerApply()
	unlockLedger()
	dvCommit()
	metrics.ClusterRefreshCutoverLockDurationUs.WithLabelValues().Observe(float64(time.Since(cutoverStart).Microseconds()))
	t.recordRefreshPublishedAndCleanup(ctx, log, expectedVer, pub, result, reclaimIDs)
}

func (t *clusterRefreshTask) recordRefreshPublishedAndCleanup(
	ctx context.Context,
	log *mlog.Logger,
	expectedVer int64,
	pub *clusteringpb.ClusterSnapshotRef,
	result *workerpb.ClusterRefreshResult,
	reclaimIDs []int64,
) {
	for _, op := range result.GetOperations() {
		if op != "" {
			metrics.ClusterRefreshPublishTotal.WithLabelValues(op).Inc()
		}
	}
	if len(result.GetOperations()) == 0 {
		metrics.ClusterRefreshPublishTotal.WithLabelValues("accumulate").Inc()
	}
	if len(reclaimIDs) > 0 {
		metrics.ClusterRefreshAccumulatedFilesTotal.WithLabelValues().Add(float64(len(reclaimIDs)))
		deleteConsumedDeltaParquetFiles(ctx, t.mt, t.scope, reclaimIDs)
	}

	log.Info(ctx, "ClusterStatsRefresh atomically published successor snapshot",
		mlog.Int64("fromVer", expectedVer),
		mlog.Int64("toVer", pub.GetVersion()),
		mlog.Strings("operations", result.GetOperations()))
	t.finishTerminal(indexpb.JobState_JobStateFinished, "", pub, true)
}

func (t *clusterRefreshTask) DropTaskOnWorker(cluster session.Cluster) {
	t.mu.Lock()
	nodeID := t.nodeID
	t.nodeID = 0
	t.mu.Unlock()

	if nodeID > 0 && cluster != nil {
		if err := cluster.DropClusterRefresh(nodeID, t.taskID); err != nil && !errors.Is(err, merr.ErrNodeNotFound) {
			mlog.Warn(context.TODO(), "failed to drop ClusterStatsRefresh task on worker",
				mlog.FieldTaskID(t.taskID), mlog.FieldNodeID(nodeID), mlog.Err(err))
		}
	}

	// DropTaskOnWorker is invoked by GlobalScheduler only upon terminal completion/failure
	// or explicit AbortAndRemoveTask; release the DataViewRef lease only after worker drop finishes.
	t.releaseLease()
	t.terminalOnce.Do(func() {
		if t.onTerminal != nil {
			t.onTerminal(t, nil, false)
		}
	})
}

func deleteConsumedDeltaParquetFiles(ctx context.Context, mt *meta.Meta, scope *clusteringpb.ClusterScope, deltaLogIDs []int64) {
	if mt == nil || mt.ChunkManager == nil || scope == nil || len(deltaLogIDs) == 0 {
		return
	}
	root := mt.CompactionStorageRoot()
	seen := make(map[int64]struct{}, len(deltaLogIDs))
	paths := make([]string, 0, len(deltaLogIDs))
	for _, id := range deltaLogIDs {
		if id <= 0 {
			continue
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		paths = append(paths, metautil.BuildClusterDeltaPath(root, scope, id))
	}
	if len(paths) == 0 {
		return
	}
	if err := mt.ChunkManager.MultiRemove(ctx, paths); err != nil {
		mlog.Warn(ctx, "best-effort removal of consumed CompactionDelta Parquet files failed (orphan GC will retry)",
			mlog.Int("count", len(paths)), mlog.Err(err))
	} else {
		metrics.ClusterGCReclaimedObjectsTotal.WithLabelValues("delta").Add(float64(len(paths)))
	}
}
