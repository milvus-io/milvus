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

package task

import (
	"context"
	"fmt"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/util/fileresource"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// isClusterIndexTask identifies a ClusteringCompaction task managed by the converged
// Cluster Index pipeline (Vector or Scalar R0/FullRebuild, as opposed to legacy scalar
// clustering compaction). Steady-state ClusterShuffleCompaction is handled by ClusterShuffleTask.
func isClusterIndexTask(task *datapb.CompactionTask) bool {
	if task == nil {
		return false
	}
	return task.GetType() == datapb.CompactionType_ClusteringCompaction &&
		(task.GetAnalyzeMode() == clusteringpb.AnalyzeMode_VectorClusterTrain || task.GetCandidateSnapshot() != nil)
}

func needsVectorAnalyze(task *datapb.CompactionTask) bool {
	return task != nil &&
		task.GetType() == datapb.CompactionType_ClusteringCompaction &&
		task.GetAnalyzeMode() == clusteringpb.AnalyzeMode_VectorClusterTrain &&
		task.GetAnalyzeVersion() == 0
}

func clusterTaskScope(task *datapb.CompactionTask) *clusteringpb.ClusterScope {
	return &clusteringpb.ClusterScope{
		CollectionId: task.GetCollectionID(),
		PartitionId:  task.GetPartitionID(),
		Channel:      task.GetChannel(),
		FieldId:      task.GetClusteringKeyField().GetFieldID(),
	}
}

// buildClusteringCompactionPlan constructs the DataNode CompactionPlan shared by
// ClusteringCompactionTask (legacy + Cluster Index R0/Rebuild) and ClusterShuffleTask.
func buildClusteringCompactionPlan(
	taskProto *datapb.CompactionTask,
	alloc allocator.Allocator,
	mt meta.CompactionMeta,
	ievm index.IndexEngineVersionManager,
	slotUsage int64,
	analyzeResultPath string,
	includeClusterFields bool,
) (*datapb.CompactionPlan, error) {
	compactionParams, err := compaction.GenerateJSONParams(taskProto.GetSchema())
	if err != nil {
		return nil, err
	}
	plan := &datapb.CompactionPlan{
		PlanID:                    taskProto.GetPlanID(),
		StartTime:                 taskProto.GetStartTime(),
		Type:                      taskProto.GetType(),
		Channel:                   taskProto.GetChannel(),
		CollectionTtl:             taskProto.GetCollectionTtl(),
		TotalRows:                 taskProto.GetTotalRows(),
		Schema:                    taskProto.GetSchema(),
		ClusteringKeyField:        taskProto.GetClusteringKeyField().GetFieldID(),
		MaxSegmentRows:            taskProto.GetMaxSegmentRows(),
		PreferSegmentRows:         taskProto.GetPreferSegmentRows(),
		AnalyzeResultPath:         analyzeResultPath,
		AnalyzeSegmentIds:         taskProto.GetInputSegments(),
		AnalyzeMode:               taskProto.GetAnalyzeMode(),
		PreAllocatedSegmentIDs:    taskProto.GetPreAllocatedSegmentIDs(),
		SlotUsage:                 slotUsage,
		MaxSize:                   taskProto.GetMaxSize(),
		JsonParams:                compactionParams,
		CurrentScalarIndexVersion: ievm.ResolveScalarIndexVersion(),
	}

	// The namespace compactor builds the text index inline and needs analyzer resources in ref mode.
	taskSchema := taskProto.GetSchema()
	if len(taskSchema.GetFileResourceIds()) > 0 && common.UsesNamespacePartitionKey(taskSchema) &&
		fileresource.IsRefMode(paramtable.Get().CommonCfg.DNFileResourceMode.GetValue()) {
		resources, err := mt.GetFileResources(context.Background(), taskSchema.GetFileResourceIds()...)
		if err != nil {
			mlog.Warn(context.TODO(), "get file resources for clustering compaction failed", mlog.Int64("collectionID", taskProto.GetCollectionID()), mlog.Err(err))
			return nil, merr.Wrap(err, "get file resources for compaction failed")
		}
		plan.FileResources = resources
	}

	for _, segID := range taskProto.GetInputSegments() {
		segInfo := mt.GetHealthySegment(context.TODO(), segID)
		if segInfo == nil {
			return nil, merr.WrapErrSegmentNotFound(segID)
		}
		plan.SegmentBinlogs = append(plan.SegmentBinlogs, &datapb.CompactionSegmentBinlogs{
			SegmentID:              segID,
			CollectionID:           segInfo.GetCollectionID(),
			PartitionID:            segInfo.GetPartitionID(),
			Level:                  segInfo.GetLevel(),
			ClusterGroupId:         segInfo.GetClusterGroupId(),
			VectorClusterLogs:      segInfo.GetVectorClusterLogs(),
			ClusterSnapshotVersion: segInfo.GetClusterSnapshotVersion(),
			InsertChannel:          segInfo.GetInsertChannel(),
			FieldBinlogs:           segInfo.GetBinlogs(),
			Field2StatslogPaths:    segInfo.GetStatslogs(),
			Deltalogs:              segInfo.GetDeltalogs(),
			IsSorted:               segInfo.GetIsSorted(),
			IsSortedByNamespace:    segInfo.GetIsSortedByNamespace(),
			StorageVersion:         segInfo.GetStorageVersion(),
			Manifest:               segInfo.GetManifestPath(),
			FieldLogicalSizes:      meta.SegmentFieldLogicalSizes(segInfo.SegmentInfo),
			CommitTimestamp:        segInfo.GetCommitTimestamp(),
		})
	}
	if includeClusterFields {
		if exp := taskProto.GetExpectedSnapshot(); exp != nil {
			plan.ClusterExpectedSnapshot = proto.Clone(exp).(*clusteringpb.ClusterSnapshotRef)
		}
		if cand := taskProto.GetCandidateSnapshot(); cand != nil {
			plan.ClusterCandidateSnapshot = proto.Clone(cand).(*clusteringpb.ClusterSnapshotRef)
		}
		plan.VectorClusterNumClusters = taskProto.GetNumClusters()
		plan.VectorClusterMetricType = taskProto.GetVectorClusterMetricType()
		plan.VectorClusterStableIdBegin = taskProto.GetVectorClusterStableIdBegin()
		plan.ScalarClusterGroupIdBegin = taskProto.GetScalarClusterGroupIdBegin()
		plan.VectorAnalyzeCentroidsFile = taskProto.GetVectorAnalyzeCentroidsFile()
	}
	if err := meta.WrapPluginContext(taskProto.GetCollectionID(), taskProto.GetSchema().GetProperties(), plan); err != nil {
		return nil, err
	}
	logIDRange, err := PreAllocateBinlogIDs(alloc, mt.GetSegmentInfos(taskProto.GetInputSegments()), taskProto.GetSchema())
	if err != nil {
		return nil, err
	}
	plan.BeginLogID = logIDRange.Begin // BeginLogID is deprecated, but still assign it for compatibility.
	plan.PreAllocatedLogIDs = logIDRange
	mlog.Info(context.TODO(), "Compaction handler build clustering compaction plan", mlog.Any("PreAllocatedLogIDs", logIDRange))
	return plan, nil
}

// submitCompactionPlanToWorker drops any stale plan on the previous node (idempotently),
// dispatches the plan to nodeID, and transitions the task to executing (or rolls back to pipelining).
func submitCompactionPlanToWorker(
	tp *datapb.CompactionTask,
	plan *datapb.CompactionPlan,
	nodeID int64,
	cluster session.Cluster,
	resource taskcommon.Resource,
	updateMeta func(...compactionTaskOpt) error,
) error {
	// A task requeued after a retryable worker failure still has its plan
	// registered on the previous node (the DataNode only removes a failed entry
	// on DropCompactionPlan). Drop it idempotently before resubmitting --
	// RemoveTask is a no-op for an unknown planID and DropCompactionPlan always
	// reports success -- so a resubmission to the same node is not rejected
	// with ErrDuplicatedCompactionTask, and a resubmission to a different node
	// does not leak the stale entry. The gate is NodeID alone (not RetryTimes > 0)
	// because CreateCompaction failure keeps NodeID and Process's state-change
	// refresh resets RetryTimes to 0.
	if prev := tp.GetNodeID(); prev > 0 {
		if dropErr := cluster.DropCompaction(prev, tp.GetPlanID()); dropErr != nil {
			mlog.Warn(context.TODO(),
				"failed to drop the previous plan before resubmitting compaction",
				mlog.Int64("planID", tp.GetPlanID()),
				mlog.Int64("previousNodeID", prev),
				mlog.Err(dropErr))
		}
	}
	if err := cluster.CreateCompaction(nodeID, plan, tp.GetCollectionID(), resource); err != nil {
		originNodeID := tp.GetNodeID()
		mlog.Warn(context.TODO(), "Failed to notify compaction tasks to DataNode",
			mlog.Int64("planID", tp.GetPlanID()),
			mlog.Int64("nodeID", originNodeID),
			mlog.Err(err))
		// Keep the NodeID so the next attempt still knows where to drop any stale plan.
		if metaErr := updateMeta(SetState(datapb.CompactionTaskState_pipelining)); metaErr != nil {
			mlog.Warn(context.TODO(), "updateAndSaveTaskMeta fail", mlog.Int64("planID", tp.GetPlanID()), mlog.Err(metaErr))
			return metaErr
		}
		metrics.DataCoordCompactionTaskNum.WithLabelValues(fmt.Sprintf("%d", originNodeID), tp.GetType().String(), metrics.Executing).Dec()
		metrics.DataCoordCompactionTaskNum.WithLabelValues(fmt.Sprintf("%d", meta.NullNodeID), tp.GetType().String(), metrics.Pending).Inc()
		return err
	}
	return updateMeta(SetState(datapb.CompactionTaskState_executing), SetNodeID(nodeID))
}

func validateClusterResultRowStatsPaths(mt meta.CompactionMeta, tp *datapb.CompactionTask, result *datapb.CompactionPlanResult) error {
	root := mt.CompactionStorageRoot()
	for _, seg := range result.GetSegments() {
		if seg.GetManifest() != "" || len(seg.GetVectorClusterLogs()) == 0 {
			continue
		}
		var rawPaths []string
		for _, fl := range seg.GetVectorClusterLogs() {
			for _, b := range fl.GetBinlogs() {
				if b.GetLogPath() != "" {
					rawPaths = append(rawPaths, b.GetLogPath())
				}
			}
		}
		if len(rawPaths) > 0 && !metautil.MatchesVectorClusterLogPaths(root, "", tp.GetCollectionID(), tp.GetPartitionID(), seg.GetSegmentID(), tp.GetClusteringKeyField().GetFieldID(), rawPaths) {
			return merr.WrapErrDataIntegrityMsg("cluster compaction segment %d references foreign row stats path", seg.GetSegmentID())
		}
	}
	return nil
}

// stageClusterCompactionResult validates and stages Cluster Index outputs (0 or more segments)
// inside a durable SegmentChangeGroup, transitions the task to `indexing`, and kicks off
// Sort/Index/Stats readiness work. Atomic visibility is handled by segmentChangeInspector.
func stageClusterCompactionResult(
	mt meta.CompactionMeta,
	tp *datapb.CompactionTask,
	result *datapb.CompactionPlanResult,
	updateMeta func(...compactionTaskOpt) error,
) error {
	if err := mt.ValidateSegmentStateBeforeCompleteCompactionMutation(tp); err != nil {
		_ = updateMeta(SetState(datapb.CompactionTaskState_failed), setFailReason(err.Error()))
		return nil
	}
	if err := validateClusterResultRowStatsPaths(mt, tp, result); err != nil {
		mlog.Warn(context.TODO(), "invalid cluster compaction row stats paths", mlog.Err(err))
		return err
	}
	if err := binlog.CompressCompactionBinlogs(result.GetSegments()); err != nil {
		mlog.Warn(context.TODO(), "compress compaction result binlogs failed", mlog.Err(err))
		return err
	}
	staged, err := mt.(*meta.Meta).StageClusterCompactionResult(mt.CompactionContext(), tp, result)
	if err != nil {
		return err
	}
	if err := updateMeta(SetState(datapb.CompactionTaskState_indexing), setTmpSegments(staged.NewSegmentIDs), setResultSegments(staged.NewSegmentIDs)); err != nil {
		return err
	}
	meta.NotifySegmentIndexBuild(staged.NewSegmentIDs...)
	for _, segID := range staged.NewSegmentIDs {
		select {
		case meta.GetStatsTaskChSingleton() <- segID:
		default:
		}
	}
	return nil
}

func pollClusterPublication(
	mt meta.CompactionMeta,
	tp *datapb.CompactionTask,
	updateMeta func(...compactionTaskOpt) error,
) error {
	g, err := mt.GetCompactionChangeGroup(tp)
	if err != nil {
		return err
	}
	if g == nil {
		return merr.WrapErrDataIntegrityMsg("missing cluster publication group for plan %d", tp.GetPlanID())
	}
	switch g.State {
	case model.SegmentChangeStateCommitted:
		return updateMeta(SetState(datapb.CompactionTaskState_completed))
	case model.SegmentChangeStateAborted, model.SegmentChangeStateFailed:
		return updateMeta(SetState(datapb.CompactionTaskState_failed), setFailReason(g.FailReason))
	}
	return nil
}

func abortOrCompleteClusterChangeGroup(
	mt meta.CompactionMeta,
	source model.SegmentChangeSource,
	tp *datapb.CompactionTask,
	updateMeta func(...compactionTaskOpt) error,
	reason string,
) error {
	g := mt.GetProducerChangeGroup(source, tp.GetPlanID(), tp.GetChannel())
	if g != nil && g.State == model.SegmentChangeStateCommitted && tp.GetState() != datapb.CompactionTaskState_completed {
		if err := updateMeta(SetState(datapb.CompactionTaskState_completed)); err != nil {
			return err
		}
	}
	if g != nil && !g.IsTerminal() {
		if err := mt.AbortProducerChange(context.TODO(), g, reason); err != nil {
			return err
		}
	}
	return nil
}

// ensureCandidateSnapshot allocates the deterministic CandidateSnapshot ref (and stable/group IDs)
// on the task proto for ClusterCompaction (R0 / FullRebuild) before dispatching to a worker.
func (t *ClusteringCompactionTask) ensureCandidateSnapshot(ctx context.Context) error {
	tp := t.GetTaskProto()
	if tp.GetCandidateSnapshot() != nil &&
		(tp.GetAnalyzeMode() != clusteringpb.AnalyzeMode_VectorClusterTrain || tp.GetVectorClusterStableIdBegin() > 0) &&
		(!clusterutil.IsScalarClusterDataType(tp.GetClusteringKeyField().GetDataType()) || tp.GetScalarClusterGroupIdBegin() > 0) {
		return nil
	}
	scope := clusterTaskScope(tp)
	nextVersion := tp.GetPlanID()
	if exp := tp.GetExpectedSnapshot(); exp != nil && nextVersion <= exp.GetVersion() {
		nextVersion = exp.GetVersion() + 1
	}
	// R0 / FullRebuild establishes a brand-new cluster-to-group topology, so TopologyVersion
	// advances to nextVersion (unlike RefreshStats, which preserves TopologyVersion).
	candidate := tp.GetCandidateSnapshot()
	if candidate == nil {
		candidate = &clusteringpb.ClusterSnapshotRef{
			Scope:           scope,
			Version:         nextVersion,
			Path:            metautil.BuildClusterStatsSnapshotPath(t.meta.CompactionStorageRoot(), scope.GetCollectionId(), scope.GetPartitionId(), scope.GetChannel(), scope.GetFieldId(), nextVersion),
			TopologyVersion: nextVersion,
		}
	}
	stableBegin := tp.GetVectorClusterStableIdBegin()
	if tp.GetAnalyzeMode() == clusteringpb.AnalyzeMode_VectorClusterTrain && stableBegin <= 0 {
		if t.allocator == nil {
			return merr.WrapErrServiceInternalMsg("missing allocator for initial cluster identities")
		}
		// Allocate 2*K contiguous IDs: [begin, begin+K) for stable cluster_ids and
		// [begin+K, begin+2K) for cluster_group_ids (deterministic across worker retries).
		var err error
		stableBegin, _, err = t.allocator.AllocN(2 * max(int64(1), tp.GetNumClusters()))
		if err != nil {
			return err
		}
	}
	groupBegin := tp.GetScalarClusterGroupIdBegin()
	if clusterutil.IsScalarClusterDataType(tp.GetClusteringKeyField().GetDataType()) && groupBegin <= 0 {
		if t.allocator == nil {
			return merr.WrapErrServiceInternalMsg("missing allocator for scalar cluster group IDs")
		}
		// Reserve a generous range of unique group IDs for equal-depth scalar buckets.
		maxGroups := max(int64(64), Params.DataCoordCfg.SegmentChangeGroupMaxMembers.GetAsInt64())
		var err error
		groupBegin, _, err = t.allocator.AllocN(maxGroups)
		if err != nil {
			return err
		}
	}
	return t.UpdateAndSaveTaskMeta(func(p *datapb.CompactionTask) {
		p.CandidateSnapshot = proto.Clone(candidate).(*clusteringpb.ClusterSnapshotRef)
		p.VectorClusterStableIdBegin = stableBegin
		p.ScalarClusterGroupIdBegin = groupBegin
	})
}

func (t *ClusteringCompactionTask) prepareVectorMapping(ctx context.Context, a *indexpb.AnalyzeTask) error {
	if a.GetVersion() <= 0 {
		return merr.WrapErrDataIntegrityMsg("invalid completed Analyze version")
	}
	if a.GetCentroidsFile() == "" {
		return merr.WrapErrDataIntegrityMsg("missing trained centroids file")
	}
	if err := t.ensureCandidateSnapshot(ctx); err != nil {
		return err
	}
	return t.UpdateAndSaveTaskMeta(
		SetState(datapb.CompactionTaskState_pipelining),
		func(p *datapb.CompactionTask) {
			p.AnalyzeVersion = a.GetVersion()
			p.VectorAnalyzeCentroidsFile = a.GetCentroidsFile()
		},
	)
}
