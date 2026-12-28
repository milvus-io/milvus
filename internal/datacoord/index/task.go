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

package index

import (
	"context"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/pingcap/failpoint"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	globalTask "github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/datacoord/taskresource"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/indexparamcheck"
	"github.com/milvus-io/milvus/internal/util/pklookupfixture"
	"github.com/milvus-io/milvus/internal/util/vecindexmgr"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/etcd"
	"github.com/milvus-io/milvus/pkg/v3/util/indexparams"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const enableArraySortIndexKey = "enable_array_sort_index"

// IndexVersion is the durable dispatch number, starting at one. Allow up to
// three redispatches on an empty success. A worker Retry is never capped.
const maxPKLookupEmptyResultRetries = 3

type indexBuildTask struct {
	*model.SegmentIndex

	taskSlot int64

	times *taskcommon.Times

	meta                      *meta.Meta
	indexMeta                 *IndexMeta
	handler                   meta.Handler
	chunkManager              storage.ChunkManager
	indexEngineVersionManager IndexEngineVersionManager

	resource taskresource.Cache
}

var (
	_ globalTask.Task            = (*indexBuildTask)(nil)
	_ globalTask.PublishingTask  = (*indexBuildTask)(nil)
	_ globalTask.CoordinatorTask = (*indexBuildTask)(nil)
)

var errVectorArrayFieldBinlogNotFound = errors.New("vector array field binlog not found")

func fieldSchemaForIndexBuild(schema *schemapb.CollectionSchema, field *schemapb.FieldSchema) *schemapb.FieldSchema {
	if field == nil {
		return field
	}
	for _, structField := range schema.GetStructArrayFields() {
		for _, subField := range structField.GetFields() {
			if subField.GetFieldID() == field.GetFieldID() {
				if field.GetNullable() == structField.GetNullable() {
					return field
				}
				// A struct sub-field shares its parent's row validity, including
				// when the parent is non-nullable.
				buildField := proto.Clone(field).(*schemapb.FieldSchema)
				buildField.Nullable = structField.GetNullable()
				return buildField
			}
		}
	}
	return field
}

func NewIndexBuildTask(segIndex *model.SegmentIndex,
	taskSlot int64,
	mt *meta.Meta,
	indexMeta *IndexMeta,
	handler meta.Handler,
	chunkManager storage.ChunkManager,
	indexEngineVersionManager IndexEngineVersionManager,
) *indexBuildTask {
	return &indexBuildTask{
		SegmentIndex:              segIndex,
		taskSlot:                  taskSlot,
		times:                     taskcommon.NewTimes(),
		meta:                      mt,
		indexMeta:                 indexMeta,
		handler:                   handler,
		chunkManager:              chunkManager,
		indexEngineVersionManager: indexEngineVersionManager,
	}
}

func (it *indexBuildTask) GetTaskID() int64 {
	return it.BuildID
}

// GetTaskResource prices the build by the bytes of the indexed field. It walks
// meta once and caches the answer only when the answer is exact.
//
// The distinction that matters is transient-vs-permanent. A collection whose
// schema is not cached yet, or an index whose params have not been read back
// yet, are both states that resolve on their own, and both would otherwise be
// cached as a wrong answer for the task's lifetime: without a schema
// taskresource.EstimateFieldSize cannot tell the indexed field from any other and charges
// the whole segment (10-50x for one field of a wide collection), and without an
// index type a vector build would be frozen at the scalar CPU request. So those
// two states answer with the whole segment, which bounds any one field of it,
// and do not cache: the exact field size replaces the bound next round.
//
// The whole-segment bound is deliberately an over-estimate rather than the
// floor. The task is placed on whatever this returns, so the fallback must err
// towards refusing a worker, never towards a worker accepting more than it can
// hold. Inputs gone for good answer with an uncached floor. Target liveness
// is checked before the cache; CompleteOnCoordinator retires obsolete work
// before admission, and dispatch repeats that check for concurrent drops.
func (it *indexBuildTask) GetTaskResource() taskcommon.Resource {
	// Target liveness is not immutable: check before consulting the cached price.
	segment := it.meta.GetHealthySegment(context.TODO(), it.SegmentID)
	if segment == nil ||
		!it.indexMeta.IsIndexExist(it.CollectionID, it.IndexID) {
		return taskresource.Default()
	}
	return it.resource.Get(func() (taskcommon.Resource, bool) {
		// GetIndexType answers the invalidIndex sentinel, not "", when the params
		// carry no index_type -- which is exactly what an index whose params have
		// not been read back yet looks like.
		indexParams := it.indexMeta.GetIndexParams(it.CollectionID, it.IndexID)
		indexType := meta.GetIndexType(indexParams)
		coll := it.meta.GetCollection(it.CollectionID)
		if coll == nil || coll.Schema == nil {
			if indexType == indexparamcheck.IndexFMINDEX {
				// The index params do not need the schema. An FM-index peaks at
				// several times its field, above the generic factor on the whole
				// segment, so bound it with the FM-index model on the field's
				// upper bound without a schema: its recorded size, or the whole
				// segment.
				fieldID := it.indexMeta.GetFieldIDByIndexID(it.CollectionID, it.IndexID)
				bound := taskresource.EstimateFieldSize(segment, nil, fieldID)
				return taskresource.FMIndex(EstimateFMIndexBuildPeakBytes(bound, segment.GetNumOfRows(), indexParams)), false
			}
			return taskresource.UnresolvedIndex(taskresource.EstimateSegmentSize(segment, nil)), false
		}
		if indexType == "" || indexType == meta.InvalidIndexType {
			return taskresource.UnresolvedIndex(taskresource.EstimateSegmentSize(segment, coll.Schema)), false
		}
		isVectorIndex := vecindexmgr.GetVecIndexMgrInstance().IsVecIndex(indexType)
		fieldID := it.indexMeta.GetFieldIDByIndexID(it.CollectionID, it.IndexID)
		fieldSize := taskresource.EstimateFieldSize(segment, coll.Schema, fieldID)
		if fieldSize <= 0 {
			if _, known := meta.SegmentFieldLogicalSizes(segment.SegmentInfo).GetFields()[fieldID]; !known {
				return taskresource.Default(), false
			}
		}
		// A known zero still needs the index's CPU and FM-index row overhead.
		if indexType == indexparamcheck.IndexFMINDEX {
			return taskresource.FMIndex(EstimateFMIndexBuildPeakBytes(fieldSize, segment.GetNumOfRows(), indexParams)), true
		}
		return taskresource.Index(fieldSize, isVectorIndex), true
	})
}

func (it *indexBuildTask) GetTaskSlot() int64 {
	return it.taskSlot
}

func (it *indexBuildTask) GetTaskState() taskcommon.State {
	return taskcommon.State(it.IndexState)
}

func (it *indexBuildTask) SetTaskTime(timeType taskcommon.TimeType, time time.Time) {
	it.times.SetTaskTime(timeType, time)
}

func (it *indexBuildTask) GetTaskTime(timeType taskcommon.TimeType) time.Time {
	return timeType.GetTaskTime(it.times)
}

func (it *indexBuildTask) GetTaskType() taskcommon.Type {
	return taskcommon.Index
}

func (it *indexBuildTask) GetTaskVersion() int64 {
	return it.IndexVersion
}

func (it *indexBuildTask) SetState(state indexpb.JobState, failReason string) {
	it.IndexState = commonpb.IndexState(state)
	it.FailReason = failReason
}

func (it *indexBuildTask) UpdateStateWithMeta(state indexpb.JobState, failReason string) error {
	return it.updateStateWithMeta(it.indexMeta.ctx, state, failReason)
}

func (it *indexBuildTask) updateStateWithMeta(ctx context.Context, state indexpb.JobState, failReason string) error {
	if it.indexMeta.UsesSegmentSummaries() && state == indexpb.JobState_JobStateFinished {
		return it.finishUnpublishedTask(ctx, &workerpb.IndexTaskInfo{
			BuildID: it.BuildID, State: commonpb.IndexState_Finished, FailReason: failReason,
		})
	}
	if err := it.indexMeta.UpdateIndexStateWithContext(ctx, it.BuildID, commonpb.IndexState(state), failReason); err != nil {
		return err
	}
	it.SetState(state, failReason)
	if state == indexpb.JobState_JobStateFinished {
		it.meta.RecomputeDataView(ctx, it.CollectionID)
	}
	return nil
}

func (it *indexBuildTask) updateTaskVersion(nodeID int64, indexType string) error {
	if err := it.indexMeta.updateVersion(it.BuildID, nodeID, indexType); err != nil {
		return err
	}
	it.IndexVersion++
	it.NodeID = nodeID
	if indexType != "" {
		it.IndexType = indexType
	}
	return nil
}

func (it *indexBuildTask) SetJobInfo(result *workerpb.IndexTaskInfo) error {
	if it.indexMeta.isJSONFlatIndexByID(it.CollectionID, it.IndexID) {
		// Ignore late results. The dispatch/poll guard cancels the worker and
		// durably removes the existing task before removing it from scheduling.
		return nil
	}
	if result.GetState() == commonpb.IndexState_Finished && !hasEffectiveNoRawDataANNArtifact(result.GetIndexFileKeys()) {
		required, err := it.requiresIndexArtifact(it.meta.Ctx)
		if err != nil {
			return err
		}
		if required {
			result = proto.CloneOf(result)
			result.State = commonpb.IndexState_Failed
			reason := "no effective vector index artifacts returned for no-raw-data ANN build (empty or all-null vector domain)"
			if result.GetFailReason() != "" {
				reason += ": " + result.GetFailReason()
			}
			result.FailReason = reason
		}
	}
	published, err := it.publishIndexToManifest(result)
	if err != nil {
		return err
	}
	if !published {
		return it.finishUnpublishedTask(it.meta.Ctx, result)
	}
	it.SetState(indexpb.JobState(result.GetState()), result.GetFailReason())
	return nil
}

// hasEffectiveNoRawDataANNArtifact mirrors C++ VectorMemLoader/VectorDiskLoader
// entry classification: an all-null or empty-list vector build emits only
// validity/offset sidecars and SLICE_META with no Knowhere engine payload.
func hasEffectiveNoRawDataANNArtifact(keys []string) bool {
	for _, key := range keys {
		name := path.Base(strings.ReplaceAll(key, "\\", "/"))
		if name == "" || name == "." || name == "/" || isVectorIndexSidecarOrMetaKey(name) {
			continue
		}
		return true
	}
	return false
}

func isVectorIndexSidecarOrMetaKey(name string) bool {
	if name == "SLICE_META" ||
		name == "valid_data" ||
		name == "valid_data_count" ||
		name == "empty_emb_list_offsets" {
		return true
	}
	for _, prefix := range []string{"valid_data_", "valid_data_count_", "empty_emb_list_offsets_"} {
		if strings.HasPrefix(name, prefix) && isAllASCIIUint(name[len(prefix):]) {
			return true
		}
	}
	return false
}

func isAllASCIIUint(s string) bool {
	if len(s) == 0 {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// A worker may successfully return an empty artifact set (native SkippedEmpty).
// Resolve the creation policy for live tasks, including recovered builds.
func (it *indexBuildTask) requiresIndexArtifact(ctx context.Context) (bool, error) {
	segIndex, ok := it.indexMeta.GetIndexJob(it.BuildID)
	if !ok {
		return false, nil
	}
	if _, dropped := it.droppedTargetReason(it.meta.GetSegment(ctx, segIndex.SegmentID), segIndex); dropped {
		return false, nil
	}
	collection := it.meta.GetCollection(segIndex.CollectionID)
	if collection == nil || collection.Schema == nil {
		if it.handler == nil {
			return false, merr.WrapErrServiceUnavailableMsg("collection handler unavailable for empty index build result")
		}
		var err error
		collection, err = it.handler.GetCollection(ctx, segIndex.CollectionID)
		if err != nil {
			return false, merr.Wrap(err, "resolve collection for empty index build result")
		}
		if collection == nil || collection.Schema == nil {
			return false, merr.WrapErrServiceUnavailableMsg("collection schema unavailable for empty index build result")
		}
	}
	if !collection.IsCreated() || !typeutil.IsExternalCollectionNoRawDataMode(collection.Schema) {
		return false, nil
	}
	fieldID := it.indexMeta.GetFieldIDByIndexID(segIndex.CollectionID, segIndex.IndexID)
	field := typeutil.GetFieldByID(collection.Schema, fieldID)
	if field == nil {
		return false, merr.WrapErrFieldNotFound(fieldID)
	}
	indexType := segIndex.IndexType
	if indexType == "" {
		indexType = meta.GetIndexType(it.indexMeta.GetIndexParams(segIndex.CollectionID, segIndex.IndexID))
	}
	return indexparamcheck.RequiresNoRawDataANNIndex(collection.Schema, field) &&
		indexparamcheck.IsNoRawDataANNIndexType(indexType), nil
}

func (it *indexBuildTask) finishUnpublishedTask(ctx context.Context, result *workerpb.IndexTaskInfo) error {
	if err := it.meta.FinishTask(ctx, result); err != nil {
		return err
	}
	if result.GetState() == commonpb.IndexState_Finished {
		it.meta.RecomputeDataView(ctx, it.CollectionID)
	} else if it.IndexID < 0 && result.GetState() == commonpb.IndexState_Failed {
		// Wake both consumers only after the failure is durable. They
		// recheck the current policy and build before taking action.
		it.meta.NotifySegmentChangeGroups(it.CollectionID)
		select {
		case meta.GetStatsTaskChSingleton() <- it.SegmentID:
		default:
		}
	}
	it.SetState(indexpb.JobState(result.GetState()), result.GetFailReason())
	return nil
}

// publishIndexToManifest records a completed StorageV3 index build in the
// segment manifest and in the index task metadata as one commit, and reports
// whether it took ownership of the result.
//
// The worker only uploads index files; every manifest revision for a segment
// is created here, serialized against the segment's other manifest writers by
// CommitSegmentManifest. That is what lets the entry be built from the
// segment's current revision instead of the possibly-stale revision the build
// was issued against.
func (it *indexBuildTask) publishIndexToManifest(result *workerpb.IndexTaskInfo) (bool, error) {
	switch it.indexMeta.indexKindByID(it.CollectionID, it.IndexID) {
	case indexLogicalOnlyJSONFlat:
		return false, nil
	case indexUnknown:
		return false, errIndexSchemaNotVisible()
	}
	ctx := it.meta.Ctx
	if result.GetState() != commonpb.IndexState_Finished {
		return false, nil
	}
	// A fake-finished build (a segment too small to train an index) uploads no
	// files and has no artifact to register.
	if len(result.GetIndexFileKeys()) == 0 {
		return false, nil
	}
	segment := it.meta.GetSegment(ctx, it.SegmentID)
	if segment == nil || segment.GetStorageVersion() != storage.StorageV3 || segment.GetManifestPath() == "" {
		return false, nil
	}
	// A segment dropped or compacted away while the build ran publishes no
	// further manifest revision. Record the result the legacy way and let the
	// task retire with the segment, instead of retrying a commit that a
	// manifest-less segment can never accept.
	if !meta.IsSegmentHealthy(segment) {
		return false, nil
	}
	segIdx, ok := it.indexMeta.GetIndexJob(it.BuildID)
	if !ok || segIdx == nil {
		return false, nil
	}
	// Creation pins both placement and publication mode in the path version:
	// v2 builds publish to manifests, while v0/v1 builds finish in etcd.
	// Consult the durable task, not the current switch or the worker's result,
	// so mode changes and coordinator restarts cannot redirect an active build.
	if !metautil.IsSegmentRooted(segIdx.IndexStorePathVersion) {
		return false, nil
	}
	// The index definition can be dropped while the build runs: GC's
	// recycleUnusedIndexes removes it without waiting for in-flight builds,
	// and only this build's SegmentIndex record survives. The manifest entry
	// is named from that definition (GetIndexNameByID), so publishing now
	// would mint an entry with an empty IndexName that every fail-closed
	// reader rejects and GC can therefore never retire. Record the result the
	// legacy way instead; the record goes terminal and dies with the ordinary
	// dropped-index GC path.
	if !it.indexMeta.IsIndexExist(segIdx.CollectionID, segIdx.IndexID) {
		return false, nil
	}
	// Project the worker result now so an invalid one is rejected before any
	// manifest I/O. CommitSegmentManifest repeats this under indexMeta's
	// per-buildID lock and persists that authoritative copy.
	finished, err := it.indexMeta.buildFinishedSegmentIndex(segIdx, result)
	if err != nil {
		return false, err
	}
	manifestIndex, err := meta.BuildManifestIndexInfo(it.meta, segment, finished)
	if err != nil {
		return false, err
	}
	// Reject entries that artifact loading and GC cannot resolve.
	if err := meta.ValidateManifestIndexPublishable(it.SegmentID, manifestIndex); err != nil {
		return false, err
	}

	if err := it.meta.CommitSegmentManifest(ctx, meta.SegmentManifestCommit{
		SegmentID:     it.SegmentID,
		StorageConfig: meta.CreateStorageConfig(),
		Mutation: meta.ManifestMutation{
			Type:    meta.ManifestMutationCommitUpdates,
			Updates: &packed.ManifestUpdates{Indexes: []packed.ManifestIndexInfo{manifestIndex}},
		},
		CatalogMutation: meta.SegmentCatalogMutation{
			SegmentIndexes: []meta.SegmentIndexMutation{{
				Type:         meta.SegmentIndexUpsert,
				BuildID:      it.BuildID,
				FinishedTask: result,
			}},
		},
	}); err != nil {
		// The segment can be retired between the health check above and the
		// commit. CommitSegmentManifest reports that as ErrSegmentNotFound, the
		// same benign-terminal contract the stats and L0 callers honor: record
		// the result the legacy way instead of re-polling a commit that a
		// retired segment can never accept.
		if errors.Is(err, merr.ErrSegmentNotFound) {
			mlog.Info(ctx, "segment retired during index manifest publication, recording result without it",
				mlog.Int64("buildID", it.BuildID), mlog.Int64("segmentID", it.SegmentID))
			return false, nil
		}
		return false, merr.Wrap(err, "publish index artifact through segment manifest")
	}
	return true, nil
}

func (it *indexBuildTask) resetTask(reason string) {
	it.UpdateStateWithMeta(indexpb.JobState_JobStateInit, reason)
}

func (it *indexBuildTask) dropAndResetTaskOnWorker(cluster session.Cluster, reason string) {
	if err := it.tryDropTaskOnWorker(cluster); err != nil {
		return
	}
	it.resetTask(reason)
}

// indexBuildPreparation contains only live inputs for a real worker build.
type indexBuildPreparation struct {
	segment          *meta.SegmentInfo
	segIndex         *model.SegmentIndex
	indexParams      []*commonpb.KeyValuePair
	indexType        string
	minEffectiveRows int64
	requireANN       bool
}

// requiresNoRawDataWorkerBuild reports whether a physical index task on a
// no-raw-data collection must bypass the small-segment no-build shortcut and
// run on a worker. Supported ANN vector builds always require a worker (even
// when effectiveRows is zero, so all-null domains fail authoritatively);
// user-created scalar indexes require a worker for every non-empty segment
// because QueryNode never loads raw external columns to fall back on.
func requiresNoRawDataWorkerBuild(schema *schemapb.CollectionSchema, field *schemapb.FieldSchema, indexType string, numRows int64) bool {
	if !typeutil.IsExternalCollectionNoRawDataMode(schema) || field == nil {
		return false
	}
	if typeutil.IsVectorType(field.GetDataType()) {
		return indexparamcheck.IsNoRawDataANNIndexType(indexType)
	}
	return !isNoTrainIndex(indexType) && numRows > 0
}

// CanCompleteOnCoordinator uses cached metadata only. Schema lookup, request
// preparation and persistence stay off the scheduling goroutine.
func (it *indexBuildTask) CanCompleteOnCoordinator() bool {
	segIndex, exists := it.indexMeta.GetIndexJob(it.BuildID)
	if !exists || segIndex == nil {
		return true
	}
	segment := it.meta.GetSegment(context.TODO(), segIndex.SegmentID)
	if _, dropped := it.droppedTargetReason(segment, segIndex); dropped {
		return true
	}
	switch it.indexMeta.indexKindByID(segIndex.CollectionID, segIndex.IndexID) {
	case indexLogicalOnlyJSONFlat:
		return true
	case indexUnknown:
		return false
	}
	indexType := meta.GetIndexType(it.indexMeta.GetIndexParams(segIndex.CollectionID, segIndex.IndexID))
	if segIndex.IndexID < 0 {
		return false
	}
	if isNoTrainIndex(indexType) {
		return true
	}
	collection := it.meta.GetCollection(segIndex.CollectionID)
	if collection == nil || collection.Schema == nil {
		return false
	}
	fieldID := it.indexMeta.GetFieldIDByIndexID(segIndex.CollectionID, segIndex.IndexID)
	field := typeutil.FindFieldSchemaByID(collection.Schema, fieldID)
	if field == nil {
		return false
	}
	if requiresNoRawDataWorkerBuild(collection.Schema, field, indexType, segIndex.NumRows) {
		return false
	}
	// Array indexes use element counts; leave their preparation to dispatch.
	if typeutil.IsVectorArrayType(field.GetDataType()) {
		return false
	}
	rows, _ := effectiveIndexRows(segment, segIndex.NumRows, field, collection.Schema)
	return rows < Params.DataCoordCfg.MinSegmentNumRowsToEnableIndex.GetAsInt64()
}

func (it *indexBuildTask) CompleteOnCoordinator(ctx context.Context, cluster session.Cluster) globalTask.CoordinatorResult {
	if it.indexMeta.isJSONFlatIndexByID(it.CollectionID, it.IndexID) {
		it.retireJSONFlatTask(ctx, cluster)
	} else if it.prepareForWorker(ctx) != nil {
		return globalTask.LocalNeedsWorker
	}
	switch it.GetTaskState() {
	case taskcommon.None, taskcommon.Failed, taskcommon.Finished:
		return globalTask.LocalCompleted
	default:
		return globalTask.LocalRetry
	}
}

// effectiveIndexRows returns the row count used for local admission. When an
// ordinary nullable vector lacks statistics, the segment rows are an upper
// bound. The worker must count the decoded vectors if the bound passes.
func effectiveIndexRows(segment *meta.SegmentInfo, rows int64, field *schemapb.FieldSchema, schema *schemapb.CollectionSchema) (rowCount int64, checkOnWorker bool) {
	if !field.GetNullable() || !typeutil.IsVectorType(field.GetDataType()) || typeutil.IsExternalCollection(schema) {
		return rows, false
	}
	nullCount, exists := segment.EnsureStats().GetNullCounts()[field.GetFieldID()]
	if !exists {
		if typeutil.IsVectorArrayType(field.GetDataType()) {
			return 0, false
		}
		return rows, true
	}
	return rows - nullCount, false
}

// prepareForWorker is shared with dispatch so target liveness and nullable /
// vector-array thresholds are rechecked after placement, without two rules.
func (it *indexBuildTask) prepareForWorker(ctx context.Context) *indexBuildPreparation {
	log := mlog.With(mlog.FieldTaskID(it.BuildID), mlog.FieldSegmentID(it.SegmentID))

	// Check if task exists in meta
	segIndex, exist := it.indexMeta.GetIndexJob(it.BuildID)
	if !exist || segIndex == nil {
		log.Info(ctx, "index task has not exist in meta table, removing task")
		it.SetState(indexpb.JobState_JobStateNone, "index task has not exist in meta table")
		return nil
	}

	// Check segment health and index existence
	segment := it.meta.GetSegment(ctx, segIndex.SegmentID)
	if reason, dropped := it.droppedTargetReason(segment, segIndex); dropped {
		log.Info(ctx, "task is no need to build index, marking it failed", mlog.String("reason", reason))
		it.abortForDroppedTarget(ctx, reason)
		return nil
	}

	// A recovered JSON-cast task must wait for local schema visibility before
	// either physical dispatch or the small-segment completion path.
	switch it.indexMeta.indexKindByID(segIndex.CollectionID, segIndex.IndexID) {
	case indexLogicalOnlyJSONFlat, indexUnknown:
		return nil
	}

	// Handle special cases for certain index types or small segments
	indexParams := it.indexMeta.GetIndexParams(segIndex.CollectionID, segIndex.IndexID)
	indexType := meta.GetIndexType(indexParams)
	prepared := &indexBuildPreparation{segment: segment, segIndex: segIndex, indexParams: indexParams, indexType: indexType}
	effectiveRows := segIndex.NumRows
	var checkRowsOnWorker bool
	estimatedVectorArrayVectors := int64(0)
	isVectorArrayIndex := false
	isEmbeddingListIndex := false
	skipVectorArrayThreshold := false
	fieldID := it.indexMeta.GetFieldIDByIndexID(segIndex.CollectionID, segIndex.IndexID)
	noTrain := isNoTrainIndex(indexType)
	resolveField := fieldID > 0 && !noTrain
	if resolveField {
		collectionInfo, err := it.handler.GetCollection(ctx, segIndex.CollectionID)
		if err != nil || collectionInfo == nil || collectionInfo.Schema == nil {
			log.Warn(ctx, "failed to get collection for index preparation, will retry", mlog.Err(err))
			return nil
		}
		if f := typeutil.FindFieldSchemaByID(collectionInfo.Schema, fieldID); f != nil {
			if indexparamcheck.RequiresNoRawDataANNIndex(collectionInfo.Schema, f) {
				prepared.requireANN = true
			}
			if requiresNoRawDataWorkerBuild(collectionInfo.Schema, f, indexType, segIndex.NumRows) {
				return prepared
			}
			effectiveRows, checkRowsOnWorker = effectiveIndexRows(segment, segIndex.NumRows, f, collectionInfo.Schema)
			isVectorArrayIndex = typeutil.IsVectorArrayType(f.GetDataType())
			isEmbeddingListIndex = isVectorArrayIndex && isEmbeddingListMetric(indexParams)
			validElements, exact := exactVectorArrayValidElementCount(segment, f)
			if exact {
				estimatedVectorArrayVectors = validElements
				log.Info(ctx, "vector array valid element count from segment statistics",
					mlog.FieldFieldID(f.GetFieldID()),
					mlog.Int64("validElements", validElements))
			}
			if isVectorArrayIndex && !exact {
				estimate, err := estimateVectorArrayElementCountForIndexBuild(segment.SegmentInfo, collectionInfo.Schema, f)
				if err != nil {
					failReason := "failed to estimate vector array element count, count is unknown: " + err.Error()
					log.Warn(ctx, "failed to estimate vector array element count",
						mlog.FieldFieldID(f.GetFieldID()),
						mlog.String("fieldName", f.GetName()),
						mlog.String("failReason", failReason),
						mlog.Err(err))
					if updateErr := it.updateStateWithMeta(ctx, indexpb.JobState_JobStateFailed, failReason); updateErr != nil {
						log.Warn(ctx, "failed to update vector array index task state to Failed",
							mlog.String("failReason", failReason),
							mlog.Err(updateErr))
					}
					return nil
				}
				estimatedVectorArrayVectors = estimate.vectorCount
				if estimate.emptyOnStaleSchema {
					effectiveRows = 0
					log.Info(ctx, "vector array field binlog is absent on stale schema segment, treating as empty field",
						mlog.FieldFieldID(f.GetFieldID()),
						mlog.String("fieldName", f.GetName()),
						mlog.Int32("segmentSchemaVersion", segment.GetSchemaVersion()),
						mlog.Int32("collectionSchemaVersion", collectionInfo.Schema.GetVersion()))
				}
				if estimate.manifestBacked {
					// Recovered StorageV3 segment: the element count can't be derived
					// from the empty in-memory binlog arrays. Skip the element-count
					// threshold so DataCoord doesn't fake-finish/block a build that the
					// manifest-aware worker can complete.
					skipVectorArrayThreshold = true
					log.Info(ctx, "vector array element count unknown for manifest-backed segment, skipping element-count threshold",
						mlog.FieldFieldID(f.GetFieldID()),
						mlog.String("fieldName", f.GetName()),
						mlog.String("manifestPath", segment.GetManifestPath()))
				}
			}
		} else if typeutil.IsExternalCollectionNoRawDataMode(collectionInfo.Schema) {
			log.Warn(ctx, "failed to resolve indexed field for no-raw-data task, will retry", mlog.FieldFieldID(fieldID))
			return nil
		}
	}
	minRowsToBuildIndex := Params.DataCoordCfg.MinSegmentNumRowsToEnableIndex.GetAsInt64()
	// A system PK index is required even on a one-row segment.
	if segIndex.IndexID < 0 {
		minRowsToBuildIndex = 0
	}
	rowCountBelowThreshold := effectiveRows < minRowsToBuildIndex
	vectorArrayVectorCountBelowThreshold := false
	indexDataBelowThreshold := rowCountBelowThreshold
	if isVectorArrayIndex {
		// Element-level ArrayOfVector indexes are built from flattened inner vectors,
		// so row count alone should not block index building. MaxSim metrics build
		// EmbList indexes and additionally require enough logical rows.
		vectorArrayVectorCountBelowThreshold = !skipVectorArrayThreshold && estimatedVectorArrayVectors < minRowsToBuildIndex
		indexDataBelowThreshold = vectorArrayVectorCountBelowThreshold ||
			(isEmbeddingListIndex && rowCountBelowThreshold)
	}
	if segIndex.IndexID >= 0 && (noTrain || indexDataBelowThreshold) {
		log.Info(ctx, "segment does not need index really, marking as finished",
			mlog.Int64("numRows", segIndex.NumRows),
			mlog.Int64("effectiveRows", effectiveRows),
			mlog.Int64("estimatedVectorArrayVectors", estimatedVectorArrayVectors),
			mlog.Int64("minRowsToBuildIndex", minRowsToBuildIndex),
			mlog.String("indexType", indexType),
			mlog.Bool("vectorArrayIndex", isVectorArrayIndex),
			mlog.Bool("embeddingListIndex", isEmbeddingListIndex),
			mlog.Bool("rowCountBelowThreshold", rowCountBelowThreshold),
			mlog.Bool("vectorArrayVectorCountBelowThreshold", vectorArrayVectorCountBelowThreshold),
			mlog.Bool("indexDataBelowThreshold", indexDataBelowThreshold),
		)
		now := time.Now()
		it.SetTaskTime(taskcommon.TimeStart, now)
		it.SetTaskTime(taskcommon.TimeEnd, now)
		if err := it.updateStateWithMeta(ctx, indexpb.JobState_JobStateFinished, "fake finished index success"); err != nil {
			log.Warn(ctx, "failed to mark index task as finished", mlog.Err(err))
			return nil
		}
		return nil
	}

	if checkRowsOnWorker && minRowsToBuildIndex > 0 {
		prepared.minEffectiveRows = minRowsToBuildIndex
	}
	return prepared
}

func (it *indexBuildTask) CreateTaskOnWorker(nodeID int64, cluster session.Cluster, resource taskcommon.Resource) {
	ctx := context.TODO()
	if it.indexMeta.isJSONFlatIndexByID(it.CollectionID, it.IndexID) {
		it.retireJSONFlatTask(ctx, cluster)
		return
	}
	prepared := it.prepareForWorker(ctx)
	if prepared == nil {
		return
	}
	segment, segIndex := prepared.segment, prepared.segIndex
	indexParams, indexType := prepared.indexParams, prepared.indexType
	log := mlog.With(mlog.FieldTaskID(it.BuildID), mlog.FieldSegmentID(it.SegmentID))

	// Create job request
	req, err := it.prepareJobRequest(ctx, segment, segIndex, indexParams, indexType)
	if err != nil {
		log.Warn(ctx, "failed to prepare job request", mlog.Err(err))
		return
	}
	req.MinEffectiveRows = prepared.minEffectiveRows

	// Persist the dispatched type with the corresponding attempt version.
	actualIndexType := ""
	if prepared.requireANN {
		actualIndexType = common.GetIndexType(req.GetIndexParams())
	}
	if err := it.updateTaskVersion(nodeID, actualIndexType); err != nil {
		log.Warn(ctx, "failed to update task version", mlog.Err(err))
		return
	}

	defer func() {
		if err != nil {
			it.tryDropTaskOnWorker(cluster)
		}
	}()

	failpoint.Inject("bindPKLookupDispatch", func(value failpoint.Value) {
		cfg := &Params.DataCoordCfg
		pklookupfixture.Bind(value, req, it.IndexID, nodeID, map[string]string{
			cfg.EnableCompaction.Key:               cfg.EnableCompaction.GetValue(),
			cfg.EnableAutoCompaction.Key:           cfg.EnableAutoCompaction.GetValue(),
			cfg.EnableSortCompaction.Key:           cfg.EnableSortCompaction.GetValue(),
			cfg.SegmentPKReadyPolicy.Key:           cfg.SegmentPKReadyPolicy.GetValue(),
			cfg.SegmentChangeEnabled.Key:           cfg.SegmentChangeEnabled.GetValue(),
			cfg.WriteSegmentIndexToManifest.Key:    cfg.WriteSegmentIndexToManifest.GetValue(),
			cfg.MinSegmentNumRowsToEnableIndex.Key: cfg.MinSegmentNumRowsToEnableIndex.GetValue(),
		})
	})
	// Send request to worker
	if err = cluster.CreateIndex(nodeID, req, resource); err != nil {
		log.Warn(ctx, "failed to send job to worker", mlog.Err(err))
		return
	}

	// Update state to in progress
	if err = it.UpdateStateWithMeta(indexpb.JobState_JobStateInProgress, ""); err != nil {
		log.Warn(ctx, "failed to update task state", mlog.Err(err))
		return
	}

	log.Info(ctx, "index task assigned successfully")
}

func isEmbeddingListMetric(indexParams []*commonpb.KeyValuePair) bool {
	metricType, err := GetIndexParam(indexParams, common.MetricTypeKey)
	if err != nil {
		return false
	}
	switch strings.ToUpper(metricType) {
	case metric.MaxSim,
		metric.MaxSimCosine,
		metric.MaxSimL2,
		metric.MaxSimIP,
		metric.MaxSimHamming,
		metric.MaxSimJaccard:
		return true
	default:
		return false
	}
}

// exactVectorArrayValidElementCount returns the valid element count of an
// element-nullable VectorArray field recorded in the segment Statistics. The
// byte-size estimate counts the offset/validity overhead of null elements as
// vectors, so the recorded count replaces it whenever it exists. Segments
// written before the count was recorded have no entry and keep the estimate.
func exactVectorArrayValidElementCount(segment *meta.SegmentInfo, field *schemapb.FieldSchema) (int64, bool) {
	if segment == nil || !typeutil.IsVectorArrayType(field.GetDataType()) || !field.GetElementNullable() {
		return 0, false
	}
	count, ok := segment.EnsureStats().GetValidElementCounts()[field.GetFieldID()]
	return count, ok
}

type vectorArrayElementCountEstimate struct {
	vectorCount        int64
	emptyOnStaleSchema bool
	// manifestBacked is set for a recovered StorageV3 segment whose in-memory
	// binlog arrays are empty: the element count can't be derived here, but the
	// manifest-aware worker build can, so the pre-check must not fail or
	// fake-finish — it lets the build proceed.
	manifestBacked bool
}

func estimateVectorArrayElementCountForIndexBuild(segment *datapb.SegmentInfo, schema *schemapb.CollectionSchema, field *schemapb.FieldSchema) (vectorArrayElementCountEstimate, error) {
	count, err := estimateVectorArrayElementCount(segment, field)
	if err == nil {
		return vectorArrayElementCountEstimate{vectorCount: count}, nil
	}
	if isMissingVectorArrayFieldOnStaleSchema(err, segment, schema, field) {
		// An added sub-field has no binlog in an older segment even when its
		// parent struct is non-nullable. It contributes zero indexed vectors.
		return vectorArrayElementCountEstimate{emptyOnStaleSchema: true}, nil
	}
	if errors.Is(err, errVectorArrayFieldBinlogNotFound) && segment.GetManifestPath() != "" {
		// A recovered StorageV3 segment reloads with empty in-memory binlog arrays
		// (per-field KVs are not persisted), so the element count is unknowable
		// here — but the manifest is authoritative and the worker build reads it.
		// Don't fail the pre-check; let the manifest-aware build proceed.
		return vectorArrayElementCountEstimate{manifestBacked: true}, nil
	}
	return vectorArrayElementCountEstimate{}, err
}

func estimateVectorArrayElementCount(segment *datapb.SegmentInfo, field *schemapb.FieldSchema) (int64, error) {
	if segment == nil {
		return 0, merr.WrapErrServiceInternalMsg("segment info is nil")
	}
	if field == nil {
		return 0, merr.WrapErrServiceInternalMsg("field schema is nil")
	}
	elementSize, err := vectorArrayElementSize(field)
	if err != nil {
		return 0, err
	}

	var totalPayloadBytes int64
	var seenFieldLog bool
	for _, fieldBinlog := range segment.GetBinlogs() {
		if !fieldBinlogContainsField(fieldBinlog, field.GetFieldID()) {
			continue
		}

		seenFieldLog = true
		for _, binlog := range fieldBinlog.GetBinlogs() {
			payloadBytes := binlog.GetMemorySize()
			if payloadBytes <= 0 {
				continue
			}

			// VectorArrayFieldData stores each logical row with a 4-byte inner-vector byte length.
			payloadBytes -= binlog.GetEntriesNum() * 4
			if field.GetNullable() {
				payloadBytes -= binlog.GetEntriesNum()
			}
			if payloadBytes > 0 {
				totalPayloadBytes += payloadBytes
			}
		}
	}

	if !seenFieldLog {
		return 0, merr.WrapErrServiceInternalErr(errVectorArrayFieldBinlogNotFound, "fieldID=%d", field.GetFieldID())
	}
	return totalPayloadBytes / elementSize, nil
}

func isMissingVectorArrayFieldOnStaleSchema(err error, segment *datapb.SegmentInfo, schema *schemapb.CollectionSchema, field *schemapb.FieldSchema) bool {
	if !errors.Is(err, errVectorArrayFieldBinlogNotFound) || segment == nil || schema == nil || field == nil || segment.GetSchemaVersion() >= schema.GetVersion() {
		return false
	}
	// External Struct bindings can be refreshed in place, and V3 recovery
	// clears fake binlogs. Only the manifest can establish field presence.
	if typeutil.IsExternalCollection(schema) {
		return false
	}
	for _, structField := range schema.GetStructArrayFields() {
		for _, subField := range structField.GetFields() {
			if subField.GetFieldID() == field.GetFieldID() {
				// Two schema changes leave an old segment without this child's
				// binlog: adding the child to an existing struct (the child is
				// element-nullable) and adding the whole nullable struct with
				// AddCollectionStructField (its old rows are null struct rows,
				// whatever the child's element_nullable).
				return structField.GetNullable() || subField.GetElementNullable()
			}
		}
	}
	return field.GetNullable()
}

func fieldBinlogContainsField(fieldBinlog *datapb.FieldBinlog, fieldID int64) bool {
	if fieldBinlog.GetFieldID() == fieldID {
		return true
	}
	for _, childFieldID := range fieldBinlog.GetChildFields() {
		if childFieldID == fieldID {
			return true
		}
	}
	return false
}

func vectorArrayElementSize(field *schemapb.FieldSchema) (int64, error) {
	if field == nil {
		return 0, merr.WrapErrServiceInternalMsg("field schema is nil")
	}
	dim, err := storage.GetDimFromParams(field.GetTypeParams())
	if err != nil {
		return 0, merr.WrapErrServiceInternalErr(err, "invalid vector array dim, fieldID=%d", field.GetFieldID())
	}
	if dim <= 0 {
		return 0, merr.WrapErrParameterInvalidMsg("invalid vector array dim %d, fieldID=%d", dim, field.GetFieldID())
	}

	switch field.GetElementType() {
	case schemapb.DataType_FloatVector:
		return int64(dim) * 4, nil
	case schemapb.DataType_BinaryVector:
		return int64(dim+7) / 8, nil
	case schemapb.DataType_Float16Vector, schemapb.DataType_BFloat16Vector:
		return int64(dim) * 2, nil
	case schemapb.DataType_Int8Vector:
		return int64(dim), nil
	default:
		return 0, merr.WrapErrParameterInvalidMsg("unsupported vector array element type %s, fieldID=%d", field.GetElementType().String(), field.GetFieldID())
	}
}

// Helper method to prepare job request
func (it *indexBuildTask) prepareJobRequest(ctx context.Context, segment *meta.SegmentInfo, segIndex *model.SegmentIndex,
	indexParams []*commonpb.KeyValuePair, indexType string,
) (*workerpb.CreateJobRequest, error) {
	log := mlog.With(mlog.Int64("taskID", it.BuildID), mlog.Int64("segmentID", segment.GetID()))

	typeParams := it.indexMeta.GetTypeParams(segIndex.CollectionID, segIndex.IndexID)
	fieldID := it.indexMeta.GetFieldIDByIndexID(segIndex.CollectionID, segIndex.IndexID)

	binlogIDs := meta.GetBinLogIDs(segment, fieldID)
	totalRows := meta.GetTotalBinlogRows(segment, fieldID)

	// Update index parameters as needed: resolve legacy DiskANN defaults before
	// generic Knowhere YAML defaults so common.DiskIndex.* retains precedence over knowhere.DISKANN.build.*.
	params := indexParams
	if isDiskANNIndex(meta.GetIndexType(params)) {
		var err error
		params, err = indexparams.UpdateDiskIndexBuildParams(Params, params)
		if err != nil {
			return nil, merr.WrapErrServiceInternalErr(err, "failed to append index build params")
		}
	}

	if vecindexmgr.GetVecIndexMgrInstance().IsVecIndex(indexType) && Params.KnowhereConfig.Enable.GetAsBool() {
		var err error
		params, err = updateBuildIndexParams(meta.GetIndexType(params), params)
		if err != nil {
			return nil, merr.Wrap(err, "failed to update index build params")
		}
	}

	// Get collection info and field
	collectionInfo, err := it.handler.GetCollection(ctx, segment.GetCollectionID())
	if err != nil {
		return nil, merr.Wrap(err, "failed to get collection info")
	}
	if collectionInfo == nil || collectionInfo.Schema == nil {
		return nil, merr.WrapErrServiceUnavailableMsg("collection schema unavailable for index build")
	}

	schema := collectionInfo.Schema
	field := typeutil.GetFieldByID(schema, fieldID)
	if field == nil {
		return nil, merr.WrapErrFieldNotFound(fieldID)
	}
	effectiveIndexType := meta.GetIndexType(params)
	if indexparamcheck.RequiresNoRawDataANNIndex(schema, field) {
		// Native builders apply IndexParams with last-wins semantics and
		// TypeParams last. Deduplicate index_type so DataNode builds the exact
		// type that dispatch persists.
		params = append(DeleteParams(params, []string{common.IndexTypeKey}), &commonpb.KeyValuePair{
			Key:   common.IndexTypeKey,
			Value: effectiveIndexType,
		})
		typeParams = DeleteParams(typeParams, []string{common.IndexTypeKey})
		indexType = effectiveIndexType
	}
	if isDiskANNIndex(effectiveIndexType) {
		params, err = indexparams.UpdateDiskIndexBuildParams(Params, params)
		if err != nil {
			return nil, merr.Wrap(err, "failed to append index build params")
		}
	}
	buildField := fieldSchemaForIndexBuild(schema, field)

	if typeutil.IsArrayType(field.GetDataType()) || typeutil.IsJSONType(field.GetDataType()) {
		// Resolve the software gate for every build, including new segments of an
		// existing HYBRID index. Neither saved index nor schema params may override it.
		params = DeleteParams(params, []string{enableArraySortIndexKey})
		typeParams = DeleteParams(typeParams, []string{enableArraySortIndexKey})
		params = append(params, &commonpb.KeyValuePair{
			Key:   enableArraySortIndexKey,
			Value: strconv.FormatBool(Params.DataCoordCfg.EnableArraySortIndex.GetAsBool()),
		})
	}

	// Extract dim only for vector types to avoid unnecessary warnings
	dim := -1
	dataType := field.GetDataType()
	if typeutil.IsVectorArrayType(dataType) {
		dataType = field.GetElementType()
	}
	if typeutil.IsFixDimVectorType(dataType) {
		if dimVal, err := storage.GetDimFromParams(field.GetTypeParams()); err != nil {
			log.Warn(ctx, "failed to get dim from field type params",
				mlog.String("field type", field.GetDataType().String()), mlog.Err(err))
		} else {
			dim = dimVal
		}
	}

	// Prepare optional fields for vector index
	optionalFields, partitionKeyIsolation := it.prepareOptionalFields(ctx, collectionInfo, segment, schema, indexType, field)
	indexNonEncoding := "false"
	if it.indexEngineVersionManager.GetIndexNonEncoding() {
		indexNonEncoding = "true"
	}
	params = append(params, &commonpb.KeyValuePair{
		Key:   common.IndexNonEncoding,
		Value: indexNonEncoding,
	})

	currentVecIndexVersion := it.indexEngineVersionManager.ResolveVecIndexVersion()
	currentScalarIndexVersion := it.indexEngineVersionManager.ResolveScalarIndexVersion()
	// A new segment or retry may run after the version changed since CreateIndex.
	if err := CheckArrayIndexSupport(field, currentScalarIndexVersion); err != nil {
		return nil, err
	}

	externalSource, externalSpec, ok := it.meta.ResolveExternalSourceForBuild(segment, schema)
	if !ok {
		return nil, merr.WrapErrServiceNotReadyMsg("frozen refresh external source not ready for segment %d", segment.GetID())
	}

	// Legacy layouts are assembled by C++; segment-rooted builds below carry
	// the complete prefix derived from the owning manifest, including legacy bases.
	// external_source is passed raw (AWS-form or Milvus-form). C++ indexbuilder
	// InjectExternalSpecProperties handles Tier-1/2 endpoint derivation + AWS-form swap.
	fieldSize, readBasis := taskresource.IndexFieldSizes(segment, schema, field)
	req := &workerpb.CreateJobRequest{
		ClusterID:                 Params.CommonCfg.ClusterPrefix.GetValue(),
		IndexFilePrefix:           path.Join(it.chunkManager.RootPath(), common.SegmentIndexV0Path),
		BuildID:                   it.BuildID,
		IndexStorePathVersion:     segIndex.IndexStorePathVersion,
		IndexVersion:              segIndex.IndexVersion + 1,
		StorageConfig:             meta.CreateStorageConfig(),
		IndexParams:               params,
		TypeParams:                typeParams,
		NumRows:                   segIndex.NumRows,
		FieldSize:                 fieldSize,
		CurrentIndexVersion:       currentVecIndexVersion,
		CurrentScalarIndexVersion: currentScalarIndexVersion,
		CollectionID:              segment.GetCollectionID(),
		PartitionID:               segment.GetPartitionID(),
		SegmentID:                 segment.GetID(),
		FieldID:                   fieldID,
		FieldName:                 field.GetName(),
		FieldType:                 field.GetDataType(),
		Dim:                       int64(dim),
		DataIds:                   binlogIDs,
		OptionalScalarFields:      optionalFields,
		Field:                     buildField,
		PartitionKeyIsolation:     partitionKeyIsolation,
		StorageVersion:            segment.GetStorageVersion(),
		TaskSlot:                  it.taskSlot,
		LackBinlogRows:            segIndex.NumRows - totalRows,
		InsertLogs:                segment.GetBinlogs(),
		ReadBasisBytes:            readBasis,
		Manifest:                  segment.GetManifestPath(),
		ExternalSource:            externalSource,
		ExternalSpec:              externalSpec,
	}

	if err := meta.WrapPluginContext(segment.GetCollectionID(), schema.GetProperties(), req); err != nil {
		return nil, err
	}
	if metautil.IsSegmentRooted(segIndex.IndexStorePathVersion) {
		base, _, err := packed.UnmarshalManifestPath(segment.GetManifestPath())
		if err != nil {
			return nil, merr.Wrap(err, "resolve segment manifest for index build")
		}
		if base == "" {
			return nil, merr.WrapErrServiceInternalMsg("segment-rooted index requires a manifest base, segmentID=%d", segment.GetID())
		}
		req.IndexFilePrefix = metautil.NewIndexPathBuilder(it.chunkManager.RootPath(), segIndex.IndexStorePathVersion,
			segIndex.CollectionID, segIndex.PartitionID, segIndex.SegmentID, segIndex.BuildID, req.IndexVersion).
			WithManifestPath(segment.GetManifestPath()).BuildPrefix()
	}

	return req, nil
}

// Helper method to prepare optional fields
func (it *indexBuildTask) prepareOptionalFields(ctx context.Context, collectionInfo *meta.CollectionInfo,
	segment *meta.SegmentInfo, schema *schemapb.CollectionSchema, indexType string, field *schemapb.FieldSchema,
) ([]*indexpb.OptionalFieldInfo, bool) {
	optionalFields := make([]*indexpb.OptionalFieldInfo, 0)
	partitionKeyIsolation := false

	isVectorTypeSupported := typeutil.IsDenseFloatVectorType(field.DataType) || typeutil.IsBinaryVectorType(field.DataType)
	if Params.CommonCfg.EnableMaterializedView.GetAsBool() && isVectorTypeSupported && isMvSupported(indexType) {
		partitionKeyField, _ := typeutil.GetPartitionKeyFieldSchema(schema)
		if partitionKeyField != nil && typeutil.IsFieldDataTypeSupportMaterializedView(partitionKeyField) {
			optionalFields = append(optionalFields, &indexpb.OptionalFieldInfo{
				FieldID:     partitionKeyField.FieldID,
				FieldName:   partitionKeyField.Name,
				FieldType:   int32(partitionKeyField.DataType),
				ElementType: int32(partitionKeyField.GetElementType()),
				DataIds:     meta.GetBinLogIDs(segment, partitionKeyField.FieldID),
			})

			iso, isoErr := common.IsPartitionKeyIsolationKvEnabled(collectionInfo.Properties...)
			if isoErr != nil {
				mlog.Warn(ctx, "failed to parse partition key isolation", mlog.Err(isoErr))
			}
			if iso {
				partitionKeyIsolation = true
			}
		}
	}

	return optionalFields, partitionKeyIsolation
}

func (it *indexBuildTask) QueryTaskOnWorker(cluster session.Cluster) {
	if publish := it.QueryTaskForPublication(cluster); publish != nil {
		publish()
	}
}

func (it *indexBuildTask) QueryTaskForPublication(cluster session.Cluster) func() {
	ctx := it.indexMeta.ctx
	log := mlog.With(mlog.Int64("taskID", it.BuildID), mlog.Int64("segmentID", it.SegmentID), mlog.Int64("nodeID", it.NodeID))

	// Check if task exists in meta
	segIndex, exist := it.indexMeta.GetIndexJob(it.BuildID)
	if !exist || segIndex == nil {
		log.Info(ctx, "index task has not exist in meta table, removing task")
		if it.tryDropTaskOnWorker(cluster) != nil {
			return nil
		}
		it.SetState(indexpb.JobState_JobStateNone, "index task has not exist in meta table")
		return nil
	}

	// The index or the segment may have been dropped while the task is in
	// flight. Abort it now instead of letting the worker finish useless work.
	if reason, dropped := it.droppedTargetReason(it.meta.GetSegment(ctx, segIndex.SegmentID), segIndex); dropped {
		log.Info(ctx, "index task target dropped while in progress, aborting", mlog.String("reason", reason))
		it.abortInflightTask(ctx, cluster, reason)
		return nil
	}

	switch it.indexMeta.indexKindByID(segIndex.CollectionID, segIndex.IndexID) {
	case indexLogicalOnlyJSONFlat:
		it.retireJSONFlatTask(ctx, cluster)
		return nil
	case indexUnknown:
		return nil
	}

	results, err := cluster.QueryIndex(it.NodeID, &workerpb.QueryJobsRequest{
		ClusterID: Params.CommonCfg.ClusterPrefix.GetValue(),
		TaskIDs:   []UniqueID{it.BuildID},
	})
	if err != nil {
		log.Warn(ctx, "query index task result from worker failed", mlog.Err(err))
		it.dropAndResetTaskOnWorker(cluster, err.Error())
		return nil
	}

	// indexInfos length is always one.
	for _, info := range results.GetResults() {
		if info.GetBuildID() == it.BuildID {
			failpoint.Inject("inspectPKLookupResult", func(value failpoint.Value) {
				// The poll has no request context. Stop the pause on DataCoord shutdown.
				info = pklookupfixture.InspectResult(it.indexMeta.ctx, value, info, segIndex.IndexVersion, it.NodeID, it.SegmentID, it.IndexID)
			})
			switch info.GetState() {
			case commonpb.IndexState_Finished, commonpb.IndexState_Failed:
				log.Info(ctx, "query task index info successfully",
					mlog.Int64("taskID", it.BuildID), mlog.String("result state", info.GetState().String()),
					mlog.String("failReason", info.GetFailReason()))
				if it.IndexID < 0 && info.GetState() == commonpb.IndexState_Finished && len(info.GetIndexFileKeys()) == 0 {
					const reason = "PK lookup worker returned no artifact"
					if segIndex.IndexVersion <= maxPKLookupEmptyResultRetries {
						it.dropAndResetTaskOnWorker(cluster, reason)
						return nil
					}
					// Use the ordinary terminal result path. If persistence fails,
					// keep the worker result for the next poll of this attempt.
					info = &workerpb.IndexTaskInfo{BuildID: it.BuildID, State: commonpb.IndexState_Failed, FailReason: reason}
				}
				return func() {
					if err := it.SetJobInfo(info); err != nil {
						// Keep the worker result for the next poll on transient failures.
						// In particular, a recovered Retry task must not be sent back to
						// dispatch for transient publication errors, while permanent or
						// unrecoverable failures preserve Retry re-dispatch semantics.
						if it.GetTaskState() == taskcommon.Retry && isTransientPublishError(err) {
							it.SetState(taskcommon.InProgress, it.FailReason)
						}
						log.Warn(ctx, "failed to record index task result", mlog.Err(err))
					}
				}
			case commonpb.IndexState_Retry, commonpb.IndexState_IndexStateNone:
				log.Info(ctx, "query task index info successfully",
					mlog.Int64("taskID", it.BuildID), mlog.String("result state", info.GetState().String()),
					mlog.String("failReason", info.GetFailReason()))
				it.dropAndResetTaskOnWorker(cluster, info.GetFailReason())
			}
			// inProgress or unissued, keep InProgress state
			return nil
		}
	}
	it.UpdateStateWithMeta(indexpb.JobState_JobStateInit, "index is not in info response")
	return nil
}

// isTransientPublishError reports whether a failed SetJobInfo should keep a
// recovered Retry task InProgress so the next poll retries publication instead
// of re-dispatching. Unrecoverable errors, InputError, non-retryable codes, and
// unresolved schema visibility (indexUnknown) preserve Retry re-dispatch
// semantics so permanent failures do not poll QueryIndex indefinitely.
func isTransientPublishError(err error) bool {
	if err == nil || !retry.IsRecoverable(err) || errors.Is(err, errIndexFieldSchemaUnknown) {
		return false
	}
	if merr.GetErrorType(err) == merr.InputError || merr.IsNonRetryableErr(err) {
		return false
	}
	return merr.IsRetryableErr(err) ||
		etcd.IsRetriableEtcdErr(err) ||
		errors.Is(err, context.DeadlineExceeded)
}

const (
	IndexTaskAbortReasonSegmentDropped = "segment is dropped, index task aborted"
	indexTaskAbortReasonIndexDropped   = "index is dropped, index task aborted"
)

// droppedTargetReason reports whether the task's build target is gone: the
// segment is no longer healthy or the field index has been dropped. Both are
// irreversible, so the task can never be needed again.
func (it *indexBuildTask) droppedTargetReason(segment *meta.SegmentInfo, segIndex *model.SegmentIndex) (string, bool) {
	if !meta.IsSegmentHealthy(segment) {
		return IndexTaskAbortReasonSegmentDropped, true
	}
	if !it.indexMeta.IsIndexExist(segIndex.CollectionID, segIndex.IndexID) {
		return indexTaskAbortReasonIndexDropped, true
	}
	return "", false
}

// abortInflightTask cancels a dispatched task whose target is gone. The job is
// dropped on the worker before the terminal state is persisted: a failed drop
// RPC returns without touching meta, so the task stays InProgress and the next
// check round retries, and a DataCoord restart in between reloads it as
// InProgress and repeats the same idempotent steps. A missing node counts as
// dropped. Files the worker already uploaded, or uploads still in flight that
// the cgo code cannot interrupt, are reclaimed by the orphan index file scans
// once GC removes the record.
func (it *indexBuildTask) abortInflightTask(ctx context.Context, cluster session.Cluster, reason string) {
	if err := it.tryDropTaskOnWorker(cluster); err != nil {
		mlog.Warn(ctx, "failed to cancel index task on worker, keeping it for the next round",
			mlog.Int64("taskID", it.BuildID), mlog.Int64("nodeID", it.NodeID), mlog.Err(err))
		return
	}
	it.abortForDroppedTarget(ctx, reason)
}

// abortForDroppedTarget persists a terminal state for a task whose target is
// gone. Writing only the in-memory state would leave the SegmentIndex
// non-terminal in meta: GC skips non-terminal tasks, and every restart would
// re-enqueue it. On a meta write failure the state is left untouched so the
// next round retries.
func (it *indexBuildTask) abortForDroppedTarget(ctx context.Context, reason string) {
	if err := it.updateStateWithMeta(ctx, indexpb.JobState_JobStateFailed, reason); err != nil {
		mlog.Warn(ctx, "failed to persist aborted index task state, will retry",
			mlog.Int64("taskID", it.BuildID), mlog.String("reason", reason), mlog.Err(err))
	}
}

// retireJSONFlatTask cancels assigned work before removing its pending record.
// Do not infer "never dispatched" from Unissued: retries may retain a NodeID.
// Leave failures scheduled for retry; remove the scheduler entry only after
// catalog deletion and in-memory cleanup succeed. Any unreported uploads are
// reclaimed by the existing orphan-file GC, including its snapshot guards.
func (it *indexBuildTask) retireJSONFlatTask(ctx context.Context, cluster session.Cluster) {
	if it.NodeID != 0 {
		if err := it.tryDropTaskOnWorker(cluster); err != nil {
			return
		}
	}
	if err := it.indexMeta.retireJSONFlatTask(ctx, it.BuildID); err != nil {
		mlog.Warn(ctx, "failed to retire JSON flat task, will retry", mlog.FieldBuildID(it.BuildID), mlog.Err(err))
		return
	}
	it.SetState(indexpb.JobState_JobStateNone, indexparams.JSONFlatIndexDeprecationReason)
}

func (it *indexBuildTask) tryDropTaskOnWorker(cluster session.Cluster) error {
	ctx := context.TODO()
	log := mlog.With(mlog.Int64("taskID", it.BuildID), mlog.Int64("segmentID", it.SegmentID), mlog.Int64("nodeID", it.NodeID))

	if err := cluster.DropIndex(it.NodeID, it.BuildID); err != nil && !errors.Is(err, merr.ErrNodeNotFound) {
		log.Warn(ctx, "notify worker drop the index task failed", mlog.Err(err))
		return err
	}

	log.Info(ctx, "index task dropped successfully")
	return nil
}

func (it *indexBuildTask) DropTaskOnWorker(cluster session.Cluster) {
	it.tryDropTaskOnWorker(cluster)
}
