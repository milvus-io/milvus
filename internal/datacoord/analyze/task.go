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

package analyze

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/samber/lo"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	globalTask "github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/datacoord/taskresource"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const (
	maxAnalyzeVectorClusters = int64(1_000_000)
)

type analyzeTaskMeta interface {
	GetHealthySegment(context.Context, UniqueID) *meta.SegmentInfo
	GetCollection(UniqueID) *meta.CollectionInfo
	SelectSegments(context.Context, ...meta.SegmentFilter) []*meta.SegmentInfo
}

type analyzeTask struct {
	*indexpb.AnalyzeTask

	times *taskcommon.Times

	schema      *schemapb.CollectionSchema
	meta        analyzeTaskMeta
	analyzeMeta *AnalyzeMeta
	onComplete  func(task *indexpb.AnalyzeTask)

	resource     taskresource.Cache
	pricedSegIDs atomic.Pointer[[]int64]
}

var (
	_ globalTask.Task              = (*analyzeTask)(nil)
	_ globalTask.NodeMemoryBounded = (*analyzeTask)(nil)
	_ globalTask.StrictMemoryTask  = (*analyzeTask)(nil)
)

func NewAnalyzeTask(t *indexpb.AnalyzeTask, mt analyzeTaskMeta, analyzeMeta *AnalyzeMeta) *analyzeTask {
	task := &analyzeTask{
		AnalyzeTask: proto.Clone(t).(*indexpb.AnalyzeTask),
		times:       taskcommon.NewTimes(),
		meta:        mt,
		analyzeMeta: analyzeMeta,
	}
	coll := mt.GetCollection(t.GetCollectionID())
	if coll != nil {
		task.schema = coll.Schema
	}

	return task
}

func (at *analyzeTask) SetOnComplete(fn func(task *indexpb.AnalyzeTask)) {
	at.onComplete = fn
}

func (at *analyzeTask) SetTaskTime(timeType taskcommon.TimeType, time time.Time) {
	at.times.SetTaskTime(timeType, time)
}

func (at *analyzeTask) GetTaskTime(timeType taskcommon.TimeType) time.Time {
	return timeType.GetTaskTime(at.times)
}

func (at *analyzeTask) GetTaskVersion() int64 {
	return at.GetVersion()
}

func (at *analyzeTask) GetTaskType() taskcommon.Type {
	return taskcommon.Analyze
}

func (at *analyzeTask) GetTaskState() taskcommon.State {
	return at.State
}

// GetTaskResource prices legacy non-cluster AnalyzeTasks on the full target column,
// and prices Cluster Index V=1 Init tasks (CandidateSnapshot != nil) at trainSampleRatio (10%)
// of the single target clustering-key column over the exact segment set that will be dispatched.
func (at *analyzeTask) GetTaskResource() taskcommon.Resource {
	return at.resource.Get(func() (taskcommon.Resource, bool) {
		schema := at.schema
		if schema == nil {
			if coll := at.meta.GetCollection(at.GetCollectionID()); coll != nil {
				schema = coll.Schema
			}
		}
		cacheable := typeutil.GetFieldByID(schema, at.GetFieldID()) != nil
		if IsClusterInitAnalyzeTask(at.AnalyzeTask) {
			selected, _, dvErr := at.selectEligibleClusterInitSegments(context.TODO(), schema, at.AnalyzeTask, nil)
			if dvErr != nil || len(selected) == 0 {
				return taskresource.Default(), false
			}
			var fieldSize int64
			ids := make([]int64, 0, len(selected))
			for _, seg := range selected {
				fieldSize += taskresource.EstimateFieldSize(seg, schema, at.GetFieldID())
				ids = append(ids, seg.GetID())
			}
			if fieldSize == 0 {
				return taskresource.Default(), false
			}
			slices.Sort(ids)
			if cacheable {
				at.pricedSegIDs.Store(&ids)
			}
			return taskresource.ClusterStatsInit(fieldSize, Params.DataCoordCfg.ClusterIndexVectorTrainSampleRatio.GetAsFloat()), cacheable
		}

		var fieldSize int64
		for _, segID := range at.GetSegmentIDs() {
			segment := at.meta.GetHealthySegment(context.TODO(), segID)
			if segment == nil {
				return taskresource.Default(), false
			}
			fieldSize += taskresource.EstimateFieldSize(segment, schema, at.GetFieldID())
		}
		return taskresource.Analyze(fieldSize), cacheable
	})
}

func (at *analyzeTask) GetTaskSlot() int64 {
	return Params.DataCoordCfg.AnalyzeTaskSlotUsage.GetAsInt64()
}

// NodeMemoryShare bounds ClusterStatsInit Analyze memory on each worker to
// analyzeMaxMemoryRatio * analyzeMemoryFactor of that worker's Pod memory (GetMemoryCount).
func (at *analyzeTask) NodeMemoryShare() float64 {
	if IsClusterInitAnalyzeTask(at.AnalyzeTask) {
		return taskresource.ClusterStatsInitNodeMemoryShare()
	}
	return 0
}

func (at *analyzeTask) StrictMemoryPlacement() bool {
	return IsClusterInitAnalyzeTask(at.AnalyzeTask)
}

func (at *analyzeTask) FailOnInsufficientMemory(reason string) {
	if err := at.completeWith(&workerpb.AnalyzeResult{
		TaskID:     at.GetTaskID(),
		Version:    at.GetVersion(),
		State:      indexpb.JobState_JobStateFailed,
		FailReason: reason,
	}); err != nil {
		mlog.Warn(context.TODO(), "failed to persist insufficient-memory Analyze failure",
			mlog.FieldTaskID(at.GetTaskID()), mlog.Err(err))
		at.SetState(indexpb.JobState_JobStateFailed, reason)
	}
}

func (at *analyzeTask) SetState(state indexpb.JobState, failReason string) {
	at.State = state
	at.FailReason = failReason
}

func (at *analyzeTask) UpdateStateWithMeta(state indexpb.JobState, failReason string) error {
	if err := at.analyzeMeta.UpdateState(at.GetTaskID(), state, failReason); err != nil {
		return err
	}
	at.SetState(state, failReason)
	return nil
}

func (at *analyzeTask) UpdateVersion(nodeID int64) error {
	if err := at.analyzeMeta.UpdateVersion(at.GetTaskID(), nodeID); err != nil {
		return err
	}
	at.Version++
	at.NodeID = nodeID
	if stored := at.analyzeMeta.GetTask(at.GetTaskID()); stored != nil && stored.GetCandidateSnapshot() != nil {
		at.CandidateSnapshot = proto.Clone(stored.GetCandidateSnapshot()).(*clusteringpb.ClusterSnapshotRef)
	}
	return nil
}

func (at *analyzeTask) completeWith(result *workerpb.AnalyzeResult) error {
	if err := at.analyzeMeta.FinishTask(at.GetTaskID(), result); err != nil {
		return err
	}
	at.SetState(result.GetState(), result.GetFailReason())
	if stored := at.analyzeMeta.GetTask(at.GetTaskID()); stored != nil && at.onComplete != nil &&
		(stored.GetState() == indexpb.JobState_JobStateFinished || stored.GetState() == indexpb.JobState_JobStateFailed) {
		at.onComplete(stored)
	}
	return nil
}

func (at *analyzeTask) resetTask(reason string) {
	at.pricedSegIDs.Store(nil)
	at.resource = taskresource.Cache{}
	_ = at.UpdateStateWithMeta(indexpb.JobState_JobStateInit, reason)
}

func (at *analyzeTask) dropAndResetTaskOnWorker(cluster session.Cluster, reason string) {
	if err := at.tryDropTaskOnWorker(cluster); err != nil && !errors.Is(err, merr.ErrNodeNotFound) {
		return
	}
	at.resetTask(reason)
}

func BuildAnalyzeSegmentStats(segment *meta.SegmentInfo, fieldID int64) (*indexpb.SegmentStats, error) {
	stats := &indexpb.SegmentStats{
		ID:           segment.GetID(),
		NumRows:      segment.GetNumOfRows(),
		ManifestPath: segment.GetManifestPath(),
	}
	if stats.ManifestPath != "" {
		return stats, nil
	}
	if segment.GetStorageVersion() == storage.StorageV3 {
		return nil, merr.WrapErrDataIntegrityMsg("missing manifest for Analyze segment %d", stats.ID)
	}
	stats.LogIDs = meta.GetBinLogIDs(segment, fieldID)
	return stats, nil
}

func buildClusterReadSegment(info *meta.SegmentInfo) *datapb.CompactionSegmentBinlogs {
	return &datapb.CompactionSegmentBinlogs{
		SegmentID:       info.GetID(),
		CollectionID:    info.GetCollectionID(),
		PartitionID:     info.GetPartitionID(),
		Level:           info.GetLevel(),
		InsertChannel:   info.GetInsertChannel(),
		FieldBinlogs:    info.GetBinlogs(),
		Deltalogs:       info.GetDeltalogs(),
		StorageVersion:  info.GetStorageVersion(),
		Manifest:        info.GetManifestPath(),
		CommitTimestamp: info.GetCommitTimestamp(),
	}
}

func BuildCompactionSegmentBinlogs(info *meta.SegmentInfo) *datapb.CompactionSegmentBinlogs {
	seg := buildClusterReadSegment(info)
	seg.ClusterGroupId = info.GetClusterGroupId()
	seg.VectorClusterLogs = info.GetVectorClusterLogs()
	seg.ClusterSnapshotVersion = info.GetClusterSnapshotVersion()
	seg.Field2StatslogPaths = info.GetStatslogs()
	seg.IsSorted = info.GetIsSorted()
	seg.IsSortedByNamespace = info.GetIsSortedByNamespace()
	seg.FieldLogicalSizes = meta.SegmentFieldLogicalSizes(info.SegmentInfo)
	return seg
}

func resolveExpectedSegmentSizeFloat(mt any, collectionID int64, schema *schemapb.CollectionSchema) float64 {
	if fullMeta, ok := mt.(*meta.Meta); ok && fullMeta != nil && fullMeta.IndexCatalog != nil {
		if diskChecker, ok := fullMeta.IndexCatalog.(interface {
			AllDenseWithDiskIndex(int64, *schemapb.CollectionSchema) bool
		}); ok && diskChecker.AllDenseWithDiskIndex(collectionID, schema) {
			return Params.DataCoordCfg.DiskSegmentMaxSize.GetAsFloat() * 1024 * 1024
		}
	}
	return Params.DataCoordCfg.SegmentMaxSize.GetAsFloat() * 1024 * 1024
}

func ResolveExpectedSegmentSize(mt any, collectionID int64, schema *schemapb.CollectionSchema) int64 {
	return int64(resolveExpectedSegmentSizeFloat(mt, collectionID, schema))
}

// ClusterSegmentBytes returns the effective byte footprint of a segment across StorageV1/V2/V3.
func ClusterSegmentBytes(seg *meta.SegmentInfo, schema *schemapb.CollectionSchema) int64 {
	if seg == nil {
		return 0
	}
	var binlogBytes int64
	for _, f := range seg.GetBinlogs() {
		for _, b := range f.GetBinlogs() {
			n := max(b.GetLogSize(), b.GetMemorySize())
			if n > 0 {
				binlogBytes = meta.SaturatingAdd(binlogBytes, n)
			}
		}
	}
	var logicalBytes int64
	for _, f := range meta.SegmentFieldLogicalSizes(seg.SegmentInfo).GetFields() {
		b := int64(min(f.GetPayloadBytes()+f.GetValidityBits()/8, uint64(math.MaxInt64)))
		logicalBytes = meta.SaturatingAdd(logicalBytes, b)
	}
	var colGroupBytes int64
	for _, g := range seg.EnsureStats().GetLoadResource().GetColumnGroups() {
		if g.GetMemorySize() > 0 {
			colGroupBytes = meta.SaturatingAdd(colGroupBytes, g.GetMemorySize())
		}
	}
	if best := max(seg.GetSegmentSize(), binlogBytes, logicalBytes, colGroupBytes); best > 0 {
		return best
	}
	return taskresource.EstimateSegmentSize(seg, schema)
}

// RequiredClusterInitBytes computes initDataSizeMultiplierLimit(10) * expectedSegmentSize.
func RequiredClusterInitBytes(expectedSegmentSize int64) int64 {
	if expectedSegmentSize <= 0 {
		expectedSegmentSize = 1024 * 1024 * 1024
	}
	mult := Params.DataCoordCfg.ClusterIndexInitDataSizeMultiplierLimit.GetAsFloat()
	if mult < 0 || math.IsNaN(mult) || math.IsInf(mult, 0) {
		mult = 10.0
	}
	prod := mult * float64(expectedSegmentSize)
	if prod >= float64(math.MaxInt64) {
		return math.MaxInt64
	}
	return int64(prod)
}

// ClampMaxActiveGroups returns dataCoord.clusterIndex.maxActiveGroups clamped to [1, 384].
func ClampMaxActiveGroups() int32 {
	cfgMax := Params.DataCoordCfg.ClusterIndexMaxActiveGroups.GetAsInt64()
	if cfgMax <= 0 {
		return 1
	}
	if cfgMax > int64(clusterutil.MaxActiveClusterGroups) {
		return int32(clusterutil.MaxActiveClusterGroups)
	}
	return int32(cfgMax)
}

// EstimateClusterSegmentRows computes (maxSegmentRows, preferSegmentRows) using strictly
// Params.DataCoordCfg.ClusterIndexPreferSegmentSizeRatio.
func EstimateClusterSegmentRows(segs []*meta.SegmentInfo, schema *schemapb.CollectionSchema, expectedSegmentSize, maxRowsCap int64) (int64, int64) {
	if expectedSegmentSize <= 0 {
		expectedSegmentSize = 1024 * 1024 * 1024
	}
	var totalRows, totalBytes int64
	for _, s := range segs {
		if s == nil || s.GetNumOfRows() <= 0 {
			continue
		}
		sz := ClusterSegmentBytes(s, schema)
		if sz <= 0 {
			continue
		}
		totalRows += s.GetNumOfRows()
		totalBytes = meta.SaturatingAdd(totalBytes, sz)
	}
	var avgRowSize float64
	if totalRows > 0 && totalBytes > 0 {
		avgRowSize = float64(totalBytes) / float64(totalRows)
	} else if schema != nil {
		if width, err := typeutil.EstimateSizePerRecord(schema); err == nil && width > 0 {
			avgRowSize = float64(width)
		}
	}
	var segRows int64
	if avgRowSize > 0 {
		segRows = max(int64(1), int64(float64(expectedSegmentSize)/avgRowSize))
	} else if maxRowsCap > 0 {
		segRows = maxRowsCap
	} else {
		segRows = 1_000_000
	}
	if maxRowsCap > 0 && segRows > maxRowsCap {
		segRows = maxRowsCap
	}
	preferRatio := Params.DataCoordCfg.ClusterIndexPreferSegmentSizeRatio.GetAsFloat()
	if preferRatio <= 0 || math.IsNaN(preferRatio) {
		preferRatio = 0.8
	}
	maxSegRows := max(int64(1), segRows)
	preferSegRows := max(int64(1), int64(float64(maxSegRows)*preferRatio))
	return maxSegRows, preferSegRows
}

// TODO(M10): Refactor vector clustering metric_type resolution via the new index/schema SDK.
func resolveVectorClusterMetric(mt analyzeTaskMeta, collectionID, fieldID int64) (string, error) {
	fullMeta, ok := mt.(*meta.Meta)
	if !ok || fullMeta == nil || fullMeta.IndexCatalog == nil {
		return "L2", nil
	}
	idxGetter, ok := fullMeta.IndexCatalog.(interface {
		GetIndexesForCollection(int64, string) []*model.Index
	})
	if !ok {
		return "L2", nil
	}
	var metric string
	for _, idx := range idxGetter.GetIndexesForCollection(collectionID, "") {
		if idx == nil || idx.FieldID != fieldID || idx.IsDeleted {
			continue
		}
		for _, kv := range append(slices.Clone(idx.TypeParams), idx.IndexParams...) {
			if strings.EqualFold(kv.GetKey(), "metric_type") {
				m := strings.ToUpper(strings.TrimSpace(kv.GetValue()))
				if m != "" {
					norm, err := clusterutil.NormalizeMetricType(m)
					if err != nil {
						return "", err
					}
					if metric != "" && metric != norm {
						return "", merr.WrapErrDataIntegrityMsg("conflicting vector cluster metric_type %s vs %s", metric, norm)
					}
					metric = norm
				}
			}
		}
	}
	if metric == "" {
		return "L2", nil
	}
	return metric, nil
}

func (at *analyzeTask) selectLiveScopeSegments(ctx context.Context, scope *clusteringpb.ClusterScope) ([]*meta.SegmentInfo, bool, error) {
	fullMeta, ok := at.meta.(*meta.Meta)
	if !ok || fullMeta == nil || fullMeta.DataViewManager == nil || scope == nil || scope.GetChannel() == "" {
		return nil, false, nil
	}
	lease, err := fullMeta.DataViewManager.Latest(ctx, scope.GetCollectionId())
	if err != nil {
		return nil, true, err
	}
	if lease == nil {
		return nil, true, nil
	}
	defer lease.Deref()
	part := dataview.ClusterPartition(lease.DataView(), scope)
	if part == nil {
		return nil, true, nil
	}
	segs := make([]*meta.SegmentInfo, 0, len(part.GetSegmentIds()))
	for _, segID := range part.GetSegmentIds() {
		if info := at.meta.GetHealthySegment(ctx, segID); info != nil {
			segs = append(segs, info)
		}
	}
	return segs, true, nil
}

func (at *analyzeTask) selectEligibleClusterInitSegments(
	ctx context.Context,
	schema *schemapb.CollectionSchema,
	task *indexpb.AnalyzeTask,
	allowedIDs *[]int64,
) ([]*meta.SegmentInfo, bool, error) {
	scope := ResolveClusterTaskScope(task)
	liveSegs, usedDataView, dvErr := at.selectLiveScopeSegments(ctx, scope)
	if dvErr != nil {
		return nil, true, dvErr
	}
	var allowedSet map[int64]struct{}
	if allowedIDs != nil && len(*allowedIDs) > 0 {
		allowedSet = make(map[int64]struct{}, len(*allowedIDs))
		for _, id := range *allowedIDs {
			allowedSet[id] = struct{}{}
		}
	}
	var selected []*meta.SegmentInfo
	if usedDataView {
		for _, info := range liveSegs {
			if info == nil || info.GetNumOfRows() <= 0 || info.GetCompacted() || info.GetIsImporting() || info.GetIsInvisible() {
				continue
			}
			if allowedSet != nil {
				if _, ok := allowedSet[info.GetID()]; !ok {
					continue
				}
			}
			if clusterutil.MixLevel(info.GetLevel()) != datapb.SegmentLevel_L1 {
				continue
			}
			selected = append(selected, info)
		}
		return selected, true, nil
	}

	targetIDs := task.GetSegmentIDs()
	if allowedIDs != nil && len(*allowedIDs) > 0 {
		targetIDs = *allowedIDs
	}
	for _, segID := range targetIDs {
		info := at.meta.GetHealthySegment(ctx, segID)
		if info == nil {
			continue
		}
		selected = append(selected, info)
	}
	return selected, false, nil
}

func (at *analyzeTask) CreateTaskOnWorker(nodeID int64, cluster session.Cluster, resource taskcommon.Resource) {
	ctx := context.TODO()
	log := mlog.With(mlog.FieldTaskID(at.GetTaskID()))

	task := at.analyzeMeta.GetTask(at.GetTaskID())
	if task == nil {
		log.Info(ctx, "analyze task has not exist in meta table, remove task")
		at.SetState(indexpb.JobState_JobStateNone, "analyze task has not exist in meta table")
		return
	}

	if IsClusterInitAnalyzeTask(task) {
		at.createClusterInitTaskOnWorker(ctx, log, task, nodeID, cluster, resource)
		return
	}

	// Legacy non-cluster AnalyzeTask path (CandidateSnapshot == nil).
	if err := at.UpdateVersion(nodeID); err != nil {
		log.Warn(ctx, "failed to update task version", mlog.Err(err))
		return
	}
	req := &workerpb.AnalyzeRequest{
		ClusterID:     Params.CommonCfg.ClusterPrefix.GetValue(),
		TaskID:        at.GetTaskID(),
		CollectionID:  task.CollectionID,
		PartitionID:   task.PartitionID,
		FieldID:       task.FieldID,
		FieldName:     task.FieldName,
		FieldType:     task.FieldType,
		Dim:           task.Dim,
		SegmentStats:  make(map[int64]*indexpb.SegmentStats),
		Version:       task.Version + 1,
		StorageConfig: meta.CreateStorageConfig(),
	}

	segments := at.meta.SelectSegments(ctx, meta.SegmentFilterFunc(func(info *meta.SegmentInfo) bool {
		return meta.IsSegmentHealthy(info) && slices.Contains(task.SegmentIDs, info.ID)
	}))
	segmentsMap := lo.SliceToMap(segments, func(t *meta.SegmentInfo) (int64, *meta.SegmentInfo) {
		return t.ID, t
	})

	totalSegmentsRows := int64(0)
	totalSegmentsBytes := int64(0)
	for _, segID := range task.SegmentIDs {
		info := segmentsMap[segID]
		if info == nil {
			log.Warn(ctx, "analyze task is processing, but segment is nil, fail the task",
				mlog.FieldSegmentID(segID))
			if err := at.UpdateStateWithMeta(indexpb.JobState_JobStateFailed,
				fmt.Sprintf("segmentInfo with ID: %d is nil", segID)); err != nil {
				log.Warn(ctx, "failed to persist the failed state of the analyze task", mlog.Err(err))
			}
			return
		}
		totalSegmentsRows += info.GetNumOfRows()
		totalSegmentsBytes = meta.SaturatingAdd(totalSegmentsBytes, ClusterSegmentBytes(info, at.schema))
		stats, sErr := BuildAnalyzeSegmentStats(info, task.FieldID)
		if sErr != nil {
			_ = at.UpdateStateWithMeta(indexpb.JobState_JobStateFailed, sErr.Error())
			return
		}
		req.SegmentStats[segID] = stats
	}

	if at.schema != nil {
		for _, f := range at.schema.Fields {
			if f.FieldID == task.FieldID {
				dim, err := storage.GetDimFromParams(f.TypeParams)
				if err != nil {
					at.SetState(indexpb.JobState_JobStateInit, err.Error())
					return
				}
				req.Dim = int64(dim)

				totalSegmentsDataSize := float64(totalSegmentsBytes)
				if totalSegmentsDataSize <= 0 {
					totalSegmentsDataSize = float64(totalSegmentsRows) * float64(dim) * typeutil.VectorTypeSize(task.FieldType)
				}
				expectedSegSize := resolveExpectedSegmentSizeFloat(at.meta, task.CollectionID, at.schema)
				if maxRows := Params.DataCoordCfg.SegmentMaxRows.GetAsInt64(); expectedSegSize > 0 && maxRows > 0 {
					totalSegmentsDataSize = max(totalSegmentsDataSize, float64(totalSegmentsRows)*(expectedSegSize/float64(maxRows)))
				}
				targetClusterSize := expectedSegSize * Params.DataCoordCfg.ClusteringCompactionMaxSegmentSizeRatio.GetAsFloat()
				var numClusters int64
				if targetClusterSize > 0 {
					numClusters = int64(math.Ceil(totalSegmentsDataSize / targetClusterSize))
				}
				if numClusters < Params.DataCoordCfg.ClusteringCompactionMinCentroidsNum.GetAsInt64() {
					log.Info(ctx, "data size is too small, skip analyze task",
						mlog.Float64("segment data size", totalSegmentsDataSize),
						mlog.Int64("num clusters", numClusters),
						mlog.Int64("minimum num clusters required", Params.DataCoordCfg.ClusteringCompactionMinCentroidsNum.GetAsInt64()))
					if err := at.UpdateStateWithMeta(indexpb.JobState_JobStateFinished, ""); err != nil {
						log.Warn(ctx, "failed to persist the finished state of the analyze task", mlog.Err(err))
					}
					return
				}
				if numClusters > Params.DataCoordCfg.ClusteringCompactionMaxCentroidsNum.GetAsInt64() {
					numClusters = Params.DataCoordCfg.ClusteringCompactionMaxCentroidsNum.GetAsInt64()
				}
				req.NumClusters = numClusters
				break
			}
		}
	}

	req.MaxTrainSizeRatio = Params.DataCoordCfg.ClusteringCompactionMaxTrainSizeRatio.GetAsFloat()
	req.MinClusterSizeRatio = Params.DataCoordCfg.ClusteringCompactionMinClusterSizeRatio.GetAsFloat()
	req.MaxClusterSizeRatio = Params.DataCoordCfg.ClusteringCompactionMaxClusterSizeRatio.GetAsFloat()
	req.MaxClusterSize = Params.DataCoordCfg.ClusteringCompactionMaxClusterSize.GetAsSize()
	req.TaskSlot = Params.DataCoordCfg.AnalyzeTaskSlotUsage.GetAsInt64()

	if err := meta.WrapPluginContext(task.CollectionID, at.schema.GetProperties(), req); err != nil {
		log.Warn(ctx, "failed to prepare analyze task plugin context", mlog.Err(err))
		return
	}

	var err error
	defer func() {
		if err != nil {
			log.Warn(ctx, "assign analyze task to worker failed, try drop task on worker", mlog.Err(err))
			_ = at.tryDropTaskOnWorker(cluster)
		}
	}()
	err = cluster.CreateAnalyze(nodeID, req, resource)
	if err != nil {
		log.Warn(ctx, "assign analyze task to worker failed", mlog.Err(err))
		return
	}

	log.Info(ctx, "analyze task assigned successfully")
	if err = at.UpdateStateWithMeta(indexpb.JobState_JobStateInProgress, ""); err != nil {
		log.Warn(ctx, "failed to update task state to inProgress", mlog.Err(err))
	}
}

func (at *analyzeTask) createClusterInitTaskOnWorker(
	ctx context.Context,
	log *mlog.Logger,
	task *indexpb.AnalyzeTask,
	nodeID int64,
	cluster session.Cluster,
	resource taskcommon.Resource,
) {
	if task.GetState() != indexpb.JobState_JobStateInit {
		at.SetState(task.GetState(), task.GetFailReason())
		return
	}
	if task.GetCandidateSnapshot() == nil {
		_ = at.UpdateStateWithMeta(indexpb.JobState_JobStateFailed, "ClusterStatsInit task missing candidate snapshot")
		return
	}

	coll := at.meta.GetCollection(task.GetCollectionID())
	schema := at.schema
	if schema == nil && coll != nil {
		schema = coll.Schema
	}
	expectedSegSize := ResolveExpectedSegmentSize(at.meta, task.GetCollectionID(), schema)
	maxRowsCap := max(Params.DataCoordCfg.SegmentMaxRows.GetAsInt64(), int64(0))
	maxActiveGroups := ClampMaxActiveGroups()

	// Ensure pricing ran so dispatched segments never exceed the priced segment set.
	if at.pricedSegIDs.Load() == nil {
		_ = at.GetTaskResource()
	}
	priced := at.pricedSegIDs.Load()

	selected, usedDataView, dvErr := at.selectEligibleClusterInitSegments(ctx, schema, task, priced)
	if dvErr != nil {
		log.Warn(ctx, "failed to read DataView before ClusterStatsInit dispatch; will retry", mlog.Err(dvErr))
		return
	}
	if !usedDataView {
		targetIDs := task.GetSegmentIDs()
		if priced != nil && len(*priced) > 0 {
			targetIDs = *priced
		}
		if len(selected) < len(targetIDs) {
			_ = at.UpdateStateWithMeta(indexpb.JobState_JobStateFailed, "Analyze input segment is no longer healthy")
			return
		}
	}

	var totalRows, totalBytes int64
	for _, info := range selected {
		totalRows += info.GetNumOfRows()
		totalBytes = meta.SaturatingAdd(totalBytes, ClusterSegmentBytes(info, schema))
	}

	// If routine L1 compaction replaced priced segments while queued, re-check live scope:
	// if live scope still has eligible sorted L1 rows, invalidate cached pricing so GlobalScheduler
	// re-prices the new compacted segment set on the next tick instead of dropping Init.
	if priced != nil && (len(selected) == 0 || totalRows <= 0 || len(selected) < len(*priced)) && usedDataView {
		allLive, _, liveErr := at.selectEligibleClusterInitSegments(ctx, schema, task, nil)
		if liveErr == nil && len(allLive) > 0 {
			var liveRows int64
			for _, info := range allLive {
				liveRows += info.GetNumOfRows()
			}
			if liveRows > 0 && len(selected) == 0 {
				at.pricedSegIDs.Store(nil)
				at.resource = taskresource.Cache{}
				log.Info(ctx, "ClusterStatsInit priced segments compacted while queued; invalidated resource cache to re-price",
					mlog.Int("prevSelected", len(selected)),
					mlog.Int("liveEligible", len(allLive)))
				return
			}
		}
	}

	// initDataSizeMultiplierLimit * max_segment_size is checked strictly at admission;
	// at dispatch time we only retire without snapshot if no eligible sorted L1 rows remain.
	if len(selected) == 0 || totalRows <= 0 {
		log.Info(ctx, "ClusterStatsInit has no remaining eligible sorted L1 segments; retiring without snapshot",
			mlog.Int64("totalBytes", totalBytes),
			mlog.Bool("manual", task.GetIsManual()))
		_ = at.completeWith(&workerpb.AnalyzeResult{
			TaskID:  at.GetTaskID(),
			Version: at.GetVersion(),
			State:   indexpb.JobState_JobStateFinished,
		})
		return
	}

	isVector := clusterutil.IsVectorClusterDataType(task.GetFieldType())
	isScalar := clusterutil.IsScalarClusterDataType(task.GetFieldType())
	if !isVector && !isScalar {
		_ = at.UpdateStateWithMeta(indexpb.JobState_JobStateFailed, fmt.Sprintf("unsupported cluster key type %s", task.GetFieldType()))
		return
	}

	var (
		segmentStats map[int64]*indexpb.SegmentStats
		activeMetric string
		numClusters  int64
	)
	if isVector {
		mType, mErr := resolveVectorClusterMetric(at.meta, task.GetCollectionID(), task.GetFieldID())
		if mErr != nil {
			_ = at.UpdateStateWithMeta(indexpb.JobState_JobStateFailed, mErr.Error())
			return
		}
		activeMetric = mType
		segmentStats = make(map[int64]*indexpb.SegmentStats, len(selected))
		for _, info := range selected {
			stats, sErr := BuildAnalyzeSegmentStats(info, task.GetFieldID())
			if sErr != nil {
				_ = at.UpdateStateWithMeta(indexpb.JobState_JobStateFailed, sErr.Error())
				return
			}
			segmentStats[info.GetID()] = stats
		}
		kStar := int64(clusterutil.TargetCentroidCount(
			totalRows,
			Params.DataCoordCfg.ClusterIndexVectorCentroidGrowthExponent.GetAsFloat(),
			Params.DataCoordCfg.ClusterIndexVectorMinCentroids.GetAsInt(),
			Params.DataCoordCfg.ClusterIndexVectorMaxCentroids.GetAsInt(),
		))
		numClusters = min(max(int64(1), totalRows), min(kStar, maxAnalyzeVectorClusters))
	}
	// SegmentStats describes only the vector column on older layouts. Send
	// scalar and delete inputs from exactly the same selection as training.
	initSegments := make([]*datapb.CompactionSegmentBinlogs, 0, len(selected))
	for _, info := range selected {
		if isScalar {
			initSegments = append(initSegments, BuildCompactionSegmentBinlogs(info))
			continue
		}
		seg := buildClusterReadSegment(info)
		if seg.GetManifest() != "" {
			// V3 resolves both the data and deletes through the pinned manifest.
			seg.FieldBinlogs = nil
			seg.Deltalogs = nil
		}
		initSegments = append(initSegments, seg)
	}
	maxSegRows, preferSegRows := EstimateClusterSegmentRows(selected, schema, expectedSegSize, maxRowsCap)

	if err := at.UpdateVersion(nodeID); err != nil {
		log.Warn(ctx, "failed to update ClusterStatsInit task version", mlog.Err(err))
		return
	}
	task = at.analyzeMeta.GetTask(at.GetTaskID())
	if task == nil {
		log.Info(ctx, "analyze task removed during version update, skip dispatch")
		at.SetState(indexpb.JobState_JobStateNone, "analyze task has not exist in meta table")
		return
	}

	field := typeutil.GetFieldByID(schema, task.GetFieldID())
	sampleRatio := taskresource.ClusterStatsInitSampleRatio(0)
	maxMemoryRatio := taskresource.ClusterStatsInitMaxMemoryRatio(0)
	req := &workerpb.AnalyzeRequest{
		ClusterID:           Params.CommonCfg.ClusterPrefix.GetValue(),
		TaskID:              at.GetTaskID(),
		CollectionID:        task.GetCollectionID(),
		PartitionID:         task.GetPartitionID(),
		FieldID:             task.GetFieldID(),
		FieldName:           task.GetFieldName(),
		FieldType:           task.GetFieldType(),
		Field:               field,
		SegmentStats:        segmentStats,
		Dim:                 task.GetDim(),
		MaxTrainSizeRatio:   maxMemoryRatio,
		Version:             at.GetVersion(),
		StorageConfig:       meta.CreateStorageConfig(),
		CandidateSnapshot:   task.GetCandidateSnapshot(),
		AnalyzeTime:         task.GetAnalyzeTime(),
		MetricType:          activeMetric,
		FieldNullable:       field != nil && field.GetNullable(),
		TrainSampleRatio:    sampleRatio,
		NumClusters:         numClusters,
		TaskSlot:            Params.DataCoordCfg.AnalyzeTaskSlotUsage.GetAsInt64(),
		ClusterGroupIdBegin: task.GetClusterGroupIdBegin(),
		PreferSegmentRows:   preferSegRows,
		MaxSegmentRows:      maxSegRows,
		MaxActiveGroups:     maxActiveGroups,
		Schema:              schema,
		Segments:            initSegments,
	}
	if isVector && coll != nil {
		if ttl, err := common.GetCollectionTTL(coll.Properties); err == nil && ttl > 0 {
			req.CollectionTtlSeconds = int64(ttl / time.Second)
		}
	}
	if field != nil && isVector {
		if dim, dimErr := storage.GetDimFromParams(field.TypeParams); dimErr == nil {
			req.Dim = int64(dim)
		}
	}
	if schema != nil {
		if wrapErr := meta.WrapPluginContext(task.GetCollectionID(), schema.GetProperties(), req); wrapErr != nil {
			log.Warn(ctx, "failed to prepare ClusterStatsInit plugin context", mlog.Err(wrapErr))
			return
		}
	}

	var err error
	defer func() {
		if err != nil {
			log.Warn(ctx, "assign ClusterStatsInit task to worker failed, try drop task on worker", mlog.Err(err))
			_ = at.tryDropTaskOnWorker(cluster)
		}
	}()
	err = cluster.CreateAnalyze(nodeID, req, resource)
	if err != nil {
		log.Warn(ctx, "assign ClusterStatsInit task to worker failed", mlog.Err(err))
		if errors.Is(err, merr.ErrServiceMemoryLimitExceeded) {
			at.FailOnInsufficientMemory(err.Error())
		}
		return
	}

	log.Info(ctx, "ClusterStatsInit task assigned successfully")
	if err = at.UpdateStateWithMeta(indexpb.JobState_JobStateInProgress, ""); err != nil {
		log.Warn(ctx, "failed to update ClusterStatsInit task state to inProgress", mlog.Err(err))
	}
}

func (at *analyzeTask) QueryTaskOnWorker(cluster session.Cluster) {
	ctx := context.TODO()
	log := mlog.With(
		mlog.FieldTaskID(at.GetTaskID()),
		mlog.FieldNodeID(at.NodeID),
	)

	if IsClusterInitAnalyzeTask(at.AnalyzeTask) && at.analyzeMeta != nil {
		current := at.analyzeMeta.GetTask(at.TaskID)
		if current == nil || current.GetVersion() != at.GetVersion() || current.GetNodeID() != at.GetNodeID() {
			at.SetState(indexpb.JobState_JobStateNone, "analyze task superseded or removed")
			return
		}
	}

	resp, err := cluster.QueryAnalyze(at.NodeID, &workerpb.QueryJobsRequest{
		ClusterID: Params.CommonCfg.ClusterPrefix.GetValue(),
		TaskIDs:   []int64{at.GetTaskID()},
	})
	if err != nil {
		log.Warn(ctx, "query analyze task result from worker failed", mlog.Err(err))
		at.dropAndResetTaskOnWorker(cluster, err.Error())
		return
	}

	for _, result := range resp.GetResults() {
		if result.GetTaskID() != at.GetTaskID() {
			continue
		}
		if result.GetVersion() != 0 && at.GetVersion() != 0 && result.GetVersion() != at.GetVersion() {
			at.dropAndResetTaskOnWorker(cluster, "stale Analyze worker attempt")
			return
		}

		state := result.GetState()
		switch state {
		case indexpb.JobState_JobStateFinished, indexpb.JobState_JobStateFailed:
			log.Info(ctx, "query analyze task result success",
				mlog.String("state", state.String()),
				mlog.String("failReason", result.GetFailReason()))
			if err := at.completeWith(result); err != nil {
				log.Warn(ctx, "failed to persist Analyze result", mlog.Err(err))
			}
		case indexpb.JobState_JobStateRetry, indexpb.JobState_JobStateNone:
			log.Info(ctx, "query analyze task result success",
				mlog.String("state", state.String()),
				mlog.String("failReason", result.GetFailReason()))
			at.dropAndResetTaskOnWorker(cluster, result.GetFailReason())
		}
		return
	}

	log.Warn(ctx, "query analyze task info failed, worker does not have task info")
	_ = at.UpdateStateWithMeta(indexpb.JobState_JobStateInit, "analyze result is not in info response")
}

func (at *analyzeTask) tryDropTaskOnWorker(cluster session.Cluster) error {
	log := mlog.With(
		mlog.FieldTaskID(at.GetTaskID()),
		mlog.FieldNodeID(at.NodeID),
	)

	if err := cluster.DropAnalyze(at.NodeID, at.GetTaskID()); err != nil {
		log.Warn(context.TODO(), "failed to drop analyze task on worker", mlog.Err(err))
		return err
	}

	log.Info(context.TODO(), "dropped analyze task on worker successfully")
	return nil
}

func (at *analyzeTask) DropTaskOnWorker(cluster session.Cluster) {
	_ = at.tryDropTaskOnWorker(cluster)
}
