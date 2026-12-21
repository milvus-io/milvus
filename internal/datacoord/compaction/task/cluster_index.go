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
	"slices"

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
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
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

// buildClusteringCompactionPlan constructs the DataNode CompactionPlan shared by
// ClusterShuffleTask and legacy scalar ClusteringCompactionTask.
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
			StorageVersion:         segInfo.GetStorageVersion(),
			Manifest:               segInfo.GetManifestPath(),
			FieldLogicalSizes:      meta.SegmentFieldLogicalSizes(segInfo.SegmentInfo),
			CommitTimestamp:        segInfo.GetCommitTimestamp(),
		})
	}

	if includeClusterFields {
		if rs := taskProto.GetRouteSnapshot(); rs != nil {
			plan.RouteSnapshot = proto.Clone(rs).(*clusteringpb.ClusterSnapshotRef)
		}
		plan.VectorClusterMetricType = taskProto.GetVectorClusterMetricType()
		scope := clusterTaskScope(taskProto)
		var specialGroupID int64
		if fullMeta, ok := mt.(*meta.Meta); ok && fullMeta != nil {
			specialGroupID = fullMeta.GetClusterSpecialGroupID(scope)
			if specialGroupID <= 0 && fullMeta.ChunkManager != nil && plan.GetRouteSnapshot().GetPath() != "" {
				if snap, rErr := fullMeta.LoadClusterStatsSnapshot(mt.CompactionContext(), plan.GetRouteSnapshot().GetPath(), nil); rErr == nil && snap != nil && snap.Metadata() != nil {
					for _, gs := range snap.Metadata().GetGroups() {
						if gs.GetIsNullGroup() {
							specialGroupID = gs.GetGroupId()
							break
						}
					}
					fullMeta.UpdateClusterSpecialGroupID(scope, specialGroupID)
				}
			}
			if ver := plan.GetRouteSnapshot().GetVersion(); ver > 0 {
				fullMeta.DeltaLedger().RegisterInflight(scope, taskProto.GetPlanID(), ver)
			}
		}
		plan.SpecialClusterGroupId = specialGroupID
	}

	if err := meta.WrapPluginContext(taskProto.GetCollectionID(), taskProto.GetSchema().GetProperties(), plan); err != nil {
		return nil, err
	}
	plan.ReadBasisBytes = taskresource.BoundedSegmentBasis(taskresource.CompactionInputSize(segments, taskSchema), plan.GetMaxSize())

	var logIDRange *datapb.IDRange
	if includeClusterFields && taskProto.GetPreAllocatedSegmentIDs() != nil {
		preSegs := taskProto.GetPreAllocatedSegmentIDs().GetEnd() - taskProto.GetPreAllocatedSegmentIDs().GetBegin()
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

var errRetryableClusterSnapshotPlanRead = errors.New("retryable cluster snapshot read failure")

func isRetryableClusterSnapshotPlanErr(err error) bool {
	return errors.Is(err, errRetryableClusterSnapshotPlanRead)
}

func wrapClusterSnapshotPlanReadError(err error, snapPath string) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, merr.ErrDataIntegrity) || errors.Is(err, merr.ErrParameterInvalid) || errors.Is(err, merr.ErrIllegalCompactionPlan) {
		return err
	}
	return merr.Wrap(errors.Mark(err, errRetryableClusterSnapshotPlanRead), fmt.Sprintf("active cluster snapshot %s", snapPath))
}

// populateL2CompactionClusterPlanFields populates ClusteringKeyField, VectorClusterMetricType,
// and SpecialClusterGroupId on routine L2 MixCompaction, visible and invisible (staged Private Sort)
// L2 SortCompaction, and L2 BumpSchemaVersionCompaction plans (for both Vector and Scalar clustering keys)
// and registers visible routine L2 tasks' base snapshot version in DeltaLedger's InflightTracker.
// Whenever an active vector snapshot exists in DataView (or on a staged group) and cannot be read
// or parsed, it returns an error so BuildCompactionRequest fails/retries rather than falling back to "L2".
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
	schema := taskProto.GetSchema()
	if schema == nil && fullMeta != nil {
		if coll := fullMeta.GetCollection(segments[0].GetCollectionID()); coll != nil {
			schema = coll.Schema
		}
	}

	var stagedExpectedRef *clusteringpb.ClusterSnapshotRef
	var stagedScope *clusteringpb.ClusterScope
	if segments[0].GetIsInvisible() && fullMeta != nil {
		segID := segments[0].GetID()
		for _, g := range fullMeta.GetSegmentChangeGroupsByCollection(mt.CompactionContext(), segments[0].GetCollectionID()) {
			if g == nil || g.IsTerminal() {
				continue
			}
			if slices.Contains(g.NewSegmentIDs, segID) || slices.Contains(g.InitialSegmentIDs, segID) {
				if g.HasCluster() {
					stagedExpectedRef = g.Cluster.ExpectedSnapshot
					stagedScope = g.Cluster.ExpectedSnapshot.GetScope()
				}
				if stagedScope == nil && g.ClusterDelta != nil {
					stagedScope = g.ClusterDelta.Scope
				}
				break
			}
		}
	}

	var f *schemapb.FieldSchema
	if stagedScope != nil && stagedScope.GetFieldId() > 0 && schema != nil {
		f = typeutil.GetFieldByID(schema, stagedScope.GetFieldId())
	}
	if f == nil {
		if fullMeta != nil {
			f = fullMeta.ResolveScopeClusteringKeyField(
				segments[0].GetCollectionID(),
				segments[0].GetPartitionID(),
				segments[0].GetInsertChannel(),
				schema,
				segments...,
			)
		} else {
			f = clustering.ResolveExistingClusteringKeyField(schema)
		}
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
	var minBaseVer int64
	for _, s := range segments {
		if s != nil && s.GetClusterSnapshotVersion() > 0 && (minBaseVer == 0 || s.GetClusterSnapshotVersion() < minBaseVer) {
			minBaseVer = s.GetClusterSnapshotVersion()
		}
	}

	if clusterutil.IsVectorClusterDataType(f.GetDataType()) {
		metric := ""
		specialGroupID := fullMeta.GetClusterSpecialGroupID(scope)
		snapLoaded := false

		loadRequiredSnapshot := func(ref *clusteringpb.ClusterSnapshotRef, updateSpecialCache bool) error {
			snap, sErr := fullMeta.LoadClusterStatsSnapshot(mt.CompactionContext(), ref.GetPath(), ref)
			if sErr != nil {
				return wrapClusterSnapshotPlanReadError(sErr, ref.GetPath())
			}
			md := snap.Metadata()
			rawMetric := md.GetVector().GetMetricType()
			if rawMetric == "" {
				return merr.WrapErrDataIntegrityMsg("active vector cluster snapshot %s lacks metric_type", ref.GetPath())
			}
			norm, nErr := clusterutil.NormalizeMetricType(rawMetric)
			if nErr != nil || norm == "" {
				return merr.WrapErrDataIntegrity(nErr, "active vector cluster snapshot %s has invalid metric_type %q", ref.GetPath(), rawMetric)
			}
			metric = norm
			var snapSpecialGID int64
			for _, gs := range md.GetGroups() {
				if gs.GetIsNullGroup() {
					snapSpecialGID = gs.GetGroupId()
					break
				}
			}
			specialGroupID = snapSpecialGID
			if updateSpecialCache {
				fullMeta.UpdateClusterSpecialGroupID(scope, snapSpecialGID)
			}
			snapLoaded = true
			return nil
		}

		if stagedExpectedRef != nil && stagedExpectedRef.GetPath() != "" {
			if err := loadRequiredSnapshot(stagedExpectedRef, false); err != nil {
				return err
			}
		}
		if !snapLoaded && fullMeta.DataViewManager != nil {
			lease, err := fullMeta.DataViewManager.Latest(mt.CompactionContext(), scope.GetCollectionId())
			if err != nil {
				return wrapClusterSnapshotPlanReadError(err, "DataViewManager.Latest")
			}
			if lease != nil {
				var activeRef *clusteringpb.ClusterSnapshotRef
				if part := dataview.ClusterPartition(lease.DataView(), scope); part != nil {
					for _, ref := range part.GetClusterStats() {
						if proto.Equal(ref.GetScope(), scope) {
							activeRef = proto.Clone(ref).(*clusteringpb.ClusterSnapshotRef)
							break
						}
					}
				}
				lease.Deref()
				if activeRef != nil && activeRef.GetPath() != "" {
					if err := loadRequiredSnapshot(activeRef, true); err != nil {
						return err
					}
				}
			}
		}

		if metric == "" && taskProto.GetVectorClusterMetricType() != "" {
			if norm, nErr := clusterutil.NormalizeMetricType(taskProto.GetVectorClusterMetricType()); nErr == nil {
				metric = norm
			}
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
			metric = "L2"
		}
		plan.VectorClusterMetricType = metric
		plan.SpecialClusterGroupId = specialGroupID
	}
	if !segments[0].GetIsInvisible() && minBaseVer > 0 {
		fullMeta.DeltaLedger().RegisterInflight(scope, taskProto.GetPlanID(), minBaseVer)
	}
	return nil
}
