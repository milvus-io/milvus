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

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/datacoord/taskresource"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/util/clustering"
	"github.com/milvus-io/milvus/internal/util/fileresource"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// clusterTaskScope builds the ClusterScope key for a ClusterShuffleCompaction task.
func clusterTaskScope(task *datapb.CompactionTask) *clusteringpb.ClusterScope {
	if rs := task.GetRouteSnapshot(); rs != nil && rs.GetScope() != nil {
		return proto.Clone(rs.GetScope()).(*clusteringpb.ClusterScope)
	}
	return &clusteringpb.ClusterScope{
		CollectionId: task.GetCollectionID(),
		PartitionId:  task.GetPartitionID(),
		Channel:      task.GetChannel(),
		FieldId:      task.GetClusteringKeyField().GetFieldID(),
	}
}

func buildCompactionSegmentBinlog(segID int64, segInfo *meta.SegmentInfo) *datapb.CompactionSegmentBinlogs {
	return &datapb.CompactionSegmentBinlogs{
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
		StorageVersion:         segInfo.GetStorageVersion(),
		Manifest:               segInfo.GetManifestPath(),
		CommitTimestamp:        segInfo.GetCommitTimestamp(),
	}
}

// buildClusterShuffleCompactionPlan constructs the DataNode CompactionPlan for ClusterShuffleTask.
func buildClusterShuffleCompactionPlan(
	taskProto *datapb.CompactionTask,
	alloc allocator.Allocator,
	mt meta.CompactionMeta,
	ievm index.IndexEngineVersionManager,
	slotUsage int64,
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
		AnalyzeSegmentIds:         taskProto.GetInputSegments(),
		PreAllocatedSegmentIDs:    taskProto.GetPreAllocatedSegmentIDs(),
		SlotUsage:                 slotUsage,
		MaxSize:                   taskProto.GetMaxSize(),
		JsonParams:                compactionParams,
		CurrentScalarIndexVersion: ievm.ResolveScalarIndexVersion(),
	}

	taskSchema := taskProto.GetSchema()
	if len(taskSchema.GetFileResourceIds()) > 0 &&
		fileresource.IsRefMode(paramtable.Get().CommonCfg.DNFileResourceMode.GetValue()) {
		resources, err := mt.GetFileResources(context.Background(), taskSchema.GetFileResourceIds()...)
		if err != nil {
			mlog.Warn(context.TODO(), "get file resources for clustering compaction failed",
				mlog.Int64("collectionID", taskProto.GetCollectionID()), mlog.Err(err))
			return nil, merr.Wrap(err, "get file resources for compaction failed")
		}
		plan.FileResources = resources
	}

	segments := make([]*meta.SegmentInfo, 0, len(taskProto.GetInputSegments()))
	for _, segID := range taskProto.GetInputSegments() {
		segInfo := mt.GetHealthySegment(context.TODO(), segID)
		if segInfo == nil {
			return nil, merr.WrapErrSegmentNotFound(segID)
		}
		segments = append(segments, segInfo)
		plan.SegmentBinlogs = append(plan.SegmentBinlogs, buildCompactionSegmentBinlog(segID, segInfo))
	}

	if rs := taskProto.GetRouteSnapshot(); rs != nil {
		plan.RouteSnapshot = proto.Clone(rs).(*clusteringpb.ClusterSnapshotRef)
	}
	plan.VectorClusterMetricType = taskProto.GetVectorClusterMetricType()
	var specialGroupID int64
	if fullMeta, ok := mt.(*meta.Meta); ok && fullMeta != nil && fullMeta.ChunkManager != nil && plan.GetRouteSnapshot().GetPath() != "" {
		if snap, rErr := fullMeta.LoadClusterStatsSnapshot(mt.CompactionContext(), plan.GetRouteSnapshot().GetPath(), nil); rErr == nil && snap != nil {
			specialGroupID = meta.ResolveSnapshotSpecialGroupID(snap.Metadata())
		}
	}
	plan.SpecialClusterGroupId = specialGroupID

	if err := meta.WrapPluginContext(taskProto.GetCollectionID(), taskProto.GetSchema().GetProperties(), plan); err != nil {
		return nil, err
	}
	plan.ReadBasisBytes = taskresource.BoundedSegmentBasis(taskresource.CompactionInputSize(segments, taskSchema), plan.GetMaxSize())

	var logIDRange *datapb.IDRange
	if taskProto.GetPreAllocatedSegmentIDs() != nil {
		maxGroupMembers := max(int64(2), paramtable.Get().DataCoordCfg.SegmentChangeGroupMaxMembers.GetAsInt64())
		preSegs := min(
			maxGroupMembers,
			max(int64(0), taskProto.GetPreAllocatedSegmentIDs().GetEnd()-taskProto.GetPreAllocatedSegmentIDs().GetBegin()),
		)
		logIDRange, err = preAllocateClusterShuffleBinlogIDs(alloc, segments, taskSchema, preSegs)
	} else {
		logIDRange, err = PreAllocateBinlogIDs(alloc, segments, taskSchema)
	}
	if err != nil {
		return nil, err
	}
	plan.BeginLogID = logIDRange.Begin
	plan.PreAllocatedLogIDs = logIDRange
	mlog.Info(context.TODO(), "Compaction handler build clustering compaction plan", mlog.Any("PreAllocatedLogIDs", logIDRange))
	return plan, nil
}

func preAllocateClusterShuffleBinlogIDs(
	alloc allocator.Allocator,
	segmentInfos []*meta.SegmentInfo,
	schema *schemapb.CollectionSchema,
	preAllocatedSegCount int64,
) (*datapb.IDRange, error) {
	binlogNum := countSegmentBinlogsForPrealloc(segmentInfos, schema)
	expansion := max(int64(1), int64(paramtable.Get().DataCoordCfg.CompactionPreAllocateIDExpansionFactor.GetAsInt()))
	n := binlogNum * expansion
	if preAllocatedSegCount > 0 {
		perSeg := int64(len(schema.GetFields())) + 3
		for _, fn := range schema.GetFunctions() {
			if fn.GetType() == schemapb.FunctionType_BM25 {
				perSeg++
			}
		}
		minForOutputs := preAllocatedSegCount*perSeg + 4
		if n < minForOutputs {
			n = minForOutputs
		}
	}
	begin, end, err := alloc.AllocN(n)
	return &datapb.IDRange{Begin: begin, End: end}, err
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
	if prev := tp.GetNodeID(); prev > 0 {
		if dropErr := cluster.DropCompaction(prev, tp.GetPlanID()); dropErr != nil && !errors.Is(dropErr, merr.ErrNodeNotFound) {
			mlog.Warn(context.TODO(),
				"failed to drop the previous plan before resubmitting compaction; deferring retry to prevent concurrent writers",
				mlog.Int64("planID", tp.GetPlanID()),
				mlog.Int64("previousNodeID", prev),
				mlog.Err(dropErr))
			return dropErr
		}
	}
	originNodeID := tp.GetNodeID()
	if tp.GetNodeID() != nodeID {
		if metaErr := updateMeta(SetNodeID(nodeID)); metaErr != nil {
			return metaErr
		}
	}
	if err := cluster.CreateCompaction(nodeID, plan, tp.GetCollectionID(), resource); err != nil {
		mlog.Warn(context.TODO(), "Failed to notify compaction tasks to DataNode",
			mlog.Int64("planID", tp.GetPlanID()),
			mlog.Int64("nodeID", nodeID),
			mlog.Err(err))
		// Probe worker before dropping: if CreateCompaction timed out after the worker
		// accepted the plan, resume executing instead of killing in-flight work.
		if existing, qErr := cluster.QueryCompaction(nodeID, &datapb.CompactionStateRequest{PlanID: tp.GetPlanID()}); qErr == nil && existing != nil {
			if existing.GetState() == datapb.CompactionTaskState_executing || existing.GetState() == datapb.CompactionTaskState_completed {
				return updateMeta(SetState(datapb.CompactionTaskState_executing), SetNodeID(nodeID))
			}
		}
		dropErr := cluster.DropCompaction(nodeID, tp.GetPlanID())
		resetNode := nodeID
		if dropErr == nil || errors.Is(dropErr, merr.ErrNodeNotFound) {
			resetNode = meta.NullNodeID
		}
		if metaErr := updateMeta(SetState(datapb.CompactionTaskState_pipelining), SetNodeID(resetNode)); metaErr != nil {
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
		if len(rawPaths) > 0 && !metautil.MatchesVectorClusterLogPaths(
			root, "", tp.GetCollectionID(), tp.GetPartitionID(), seg.GetSegmentID(), tp.GetClusteringKeyField().GetFieldID(), rawPaths,
		) {
			return merr.WrapErrDataIntegrityMsg("cluster compaction segment %d references foreign row stats path", seg.GetSegmentID())
		}
	}
	return nil
}

// stageClusterCompactionResult validates and stages ClusterShuffleCompaction outputs
// inside a durable SegmentChangeGroup, transitions the task to `indexing`, and kicks off
// Sort/Index/Stats readiness work.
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
	if err := updateMeta(
		SetState(datapb.CompactionTaskState_indexing),
		setTmpSegments(staged.NewSegmentIDs),
		setResultSegments(staged.NewSegmentIDs),
	); err != nil {
		return err
	}
	meta.NotifySegmentIndexBuild(staged.NewSegmentIDs...)
	meta.NotifySegmentStatsBuild(staged.NewSegmentIDs...)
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

// populateL2CompactionClusterPlanFields populates ClusteringKeyField, VectorClusterMetricType,
// and SpecialClusterGroupId on routine L2 MixCompaction and L2 BumpSchemaVersionCompaction plans
// (for both Vector and Scalar clustering keys).
func populateL2CompactionClusterPlanFields(
	mt meta.CompactionMeta,
	taskProto *datapb.CompactionTask,
	segments []*meta.SegmentInfo,
	plan *datapb.CompactionPlan,
) error {
	if taskProto == nil || plan == nil || len(segments) == 0 || segments[0] == nil {
		return nil
	}
	if !clusterutil.HasClusterOwnership(segments[0]) {
		return nil
	}

	fullMeta, _ := mt.(*meta.Meta)
	var f *schemapb.FieldSchema
	if fullMeta != nil {
		f = fullMeta.ResolveExplicitClusteringKeyField(segments[0].GetCollectionID(), taskProto.GetSchema())
	} else {
		f = clustering.GetClusteringKeyField(taskProto.GetSchema())
	}
	if f == nil {
		return nil
	}
	plan.ClusteringKeyField = f.GetFieldID()

	if fullMeta == nil {
		return nil
	}

	scope := &clusteringpb.ClusterScope{
		CollectionId: segments[0].GetCollectionID(),
		PartitionId:  segments[0].GetPartitionID(),
		Channel:      segments[0].GetInsertChannel(),
		FieldId:      f.GetFieldID(),
	}

	if clusterutil.IsVectorClusterDataType(f.GetDataType()) {
		metric := ""
		var specialGroupID int64
		if fullMeta.DataViewManager != nil {
			lease, err := fullMeta.DataViewManager.Latest(mt.CompactionContext(), scope.GetCollectionId())
			if err != nil {
				return err
			}
			if lease != nil {
				activeRef := dataview.FindPartitionClusterSnapshotRef(fullMeta.CompactionStorageRoot(), lease.DataView(), scope)
				lease.Deref()
				if activeRef != nil && activeRef.GetPath() != "" {
					snap, sErr := fullMeta.LoadClusterStatsSnapshot(mt.CompactionContext(), activeRef.GetPath(), activeRef)
					if sErr != nil {
						return sErr
					}
					md := snap.Metadata()
					rawMetric := md.GetVector().GetMetricType()
					if rawMetric == "" {
						return merr.WrapErrDataIntegrityMsg("active vector cluster snapshot %s lacks metric_type", activeRef.GetPath())
					}
					norm, nErr := clusterutil.NormalizeMetricType(rawMetric)
					if nErr != nil || norm == "" {
						return merr.WrapErrDataIntegrity(nErr, "active vector cluster snapshot %s has invalid metric_type %q", activeRef.GetPath(), rawMetric)
					}
					metric = norm
					specialGroupID = meta.ResolveSnapshotSpecialGroupID(md)
				}
			}
		}
		if metric == "" && taskProto.GetVectorClusterMetricType() != "" {
			metric, _ = clusterutil.NormalizeMetricType(taskProto.GetVectorClusterMetricType())
		}
		if metric == "" {
			if idxGetter, ok := fullMeta.IndexCatalog.(interface {
				GetIndexesForCollection(int64, string) []*model.Index
			}); ok {
				for _, idx := range idxGetter.GetIndexesForCollection(scope.GetCollectionId(), "") {
					if idx == nil || idx.FieldID != f.GetFieldID() || idx.IsDeleted {
						continue
					}
					if m, err := funcutil.GetAttrByKeyFromRepeatedKV(common.MetricTypeKey, append(idx.TypeParams, idx.IndexParams...)); err == nil && m != "" {
						if norm, nErr := clusterutil.NormalizeMetricType(m); nErr == nil {
							metric = norm
							break
						}
					}
				}
			}
		}
		if metric == "" {
			return merr.WrapErrDataIntegrityMsg(
				"vector cluster compaction plan %d lacks metric_type for collection %d field %d",
				taskProto.GetPlanID(), scope.GetCollectionId(), f.GetFieldID(),
			)
		}
		plan.VectorClusterMetricType = metric
		plan.SpecialClusterGroupId = specialGroupID
	}
	return nil
}
