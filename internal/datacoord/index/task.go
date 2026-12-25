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
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/partitionstats"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	globalTask "github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/vecindexmgr"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/indexparams"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const enableArraySortIndexKey = "enable_array_sort_index"

type indexBuildTask struct {
	*model.SegmentIndex

	taskSlot int64

	times *taskcommon.Times

	meta                      *meta.Meta
	indexMeta                 *IndexMeta
	handler                   meta.Handler
	chunkManager              storage.ChunkManager
	indexEngineVersionManager IndexEngineVersionManager
	partitionStatsMeta        *partitionstats.PartitionStatsMeta
}

var _ globalTask.Task = (*indexBuildTask)(nil)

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
	partitionStatsMeta *partitionstats.PartitionStatsMeta,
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
		partitionStatsMeta:        partitionStatsMeta,
	}
}

func (it *indexBuildTask) GetTaskID() int64 {
	return it.BuildID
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
	if err := it.indexMeta.UpdateIndexState(it.BuildID, commonpb.IndexState(state), failReason); err != nil {
		return err
	}
	it.SetState(state, failReason)
	return nil
}

func (it *indexBuildTask) UpdateTaskVersion(nodeID int64) error {
	if err := it.indexMeta.UpdateVersion(it.BuildID, nodeID); err != nil {
		return err
	}
	it.IndexVersion++
	it.NodeID = nodeID
	return nil
}

func (it *indexBuildTask) SetJobInfo(result *workerpb.IndexTaskInfo) error {
	published, err := it.publishIndexToManifest(result)
	if err != nil {
		return err
	}
	if !published {
		if err := it.indexMeta.FinishTask(result); err != nil {
			return err
		}
	}
	it.SetState(indexpb.JobState(result.GetState()), result.GetFailReason())
	// If a clustering-compacted segment's index just finished, remap its
	// partition stats to the new segment id so the clustering compaction policy
	// keeps recognizing these rows as already clustered; otherwise it miscounts
	// them as new/unassigned data and wrongly escalates a tail compaction into a
	// full one.
	if result.GetState() == commonpb.IndexState_Finished {
		if err := it.updatePartitionStats(); err != nil {
			return err
		}
	}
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
	finished, _, err := it.indexMeta.buildFinishedSegmentIndex(segIdx, result)
	if err != nil {
		return false, err
	}
	manifestIndex, err := meta.BuildManifestIndexInfo(it.meta, segment, finished)
	if err != nil {
		return false, err
	}
	// Backstop: never commit an entry the fail-closed readers would refuse.
	// GC's retraction resolve and the startup reload both gate on
	// manifestIndexFilePathInfo, so an entry it rejects could never be retired
	// and, with the record manifest-resident, would abort every restart. Fail
	// this publish attempt - do NOT fall back to legacy - so the retry
	// surfaces the metadata bug instead of papering over it.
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

func (it *indexBuildTask) CreateTaskOnWorker(nodeID int64, cluster session.Cluster) {
	ctx := context.TODO()
	log := mlog.With(mlog.Int64("taskID", it.BuildID), mlog.Int64("segmentID", it.SegmentID))

	// Check if task exists in meta
	segIndex, exist := it.indexMeta.GetIndexJob(it.BuildID)
	if !exist || segIndex == nil {
		log.Info(ctx, "index task has not exist in meta table, removing task")
		it.SetState(indexpb.JobState_JobStateNone, "index task has not exist in meta table")
		return
	}

	// Check segment health and index existence
	segment := it.meta.GetSegment(ctx, segIndex.SegmentID)
	if reason, dropped := it.droppedTargetReason(segment, segIndex); dropped {
		log.Info(ctx, "task is no need to build index, marking it failed", mlog.String("reason", reason))
		it.abortForDroppedTarget(ctx, reason)
		return
	}

	// Handle special cases for certain index types or small segments
	indexParams := it.indexMeta.GetIndexParams(segIndex.CollectionID, segIndex.IndexID)
	indexType := meta.GetIndexType(indexParams)
	effectiveRows := segIndex.NumRows
	estimatedVectorArrayVectors := int64(0)
	isVectorArrayIndex := false
	isEmbeddingListIndex := false
	skipVectorArrayThreshold := false
	if fieldID := it.indexMeta.GetFieldIDByIndexID(segIndex.CollectionID, segIndex.IndexID); fieldID > 0 {
		if collectionInfo, err := it.handler.GetCollection(ctx, segIndex.CollectionID); err == nil {
			for _, f := range typeutil.GetAllFieldSchemas(collectionInfo.Schema) {
				if f.FieldID == fieldID {
					if f.GetNullable() && typeutil.IsVectorType(f.GetDataType()) {
						// Derive valid rows from the persisted Statistics NullCounts
						// instead of iterating field binlogs.
						nullCount, ok := segment.EnsureStats().GetNullCounts()[fieldID]
						if !ok {
							// NullCounts carries an entry for every field present
							// in the segment's data (zero included). A missing key
							// means the field was added to the schema after this
							// segment was flushed: every row reads as null, so
							// there is nothing to index.
							log.Info(ctx, "field has no NullCounts entry, treating all rows as null",
								mlog.Int64("fieldID", fieldID))
							nullCount = segIndex.NumRows
						}
						effectiveRows = segIndex.NumRows - nullCount
					}
					isVectorArrayIndex = typeutil.IsVectorArrayType(f.GetDataType())
					isEmbeddingListIndex = isVectorArrayIndex && isEmbeddingListMetric(indexParams)
					validElements, exact := exactVectorArrayValidElementCount(segment, f)
					if exact {
						estimatedVectorArrayVectors = validElements
						log.Info(ctx, "vector array valid element count from segment statistics",
							mlog.Int64("fieldID", f.GetFieldID()),
							mlog.Int64("validElements", validElements))
					}
					if isVectorArrayIndex && !exact {
						estimate, err := estimateVectorArrayElementCountForIndexBuild(segment.SegmentInfo, collectionInfo.Schema, f)
						if err != nil {
							failReason := "failed to estimate vector array element count, count is unknown: " + err.Error()
							log.Warn(ctx, "failed to estimate vector array element count",
								mlog.Int64("fieldID", f.GetFieldID()),
								mlog.String("fieldName", f.GetName()),
								mlog.String("failReason", failReason),
								mlog.Err(err))
							if updateErr := it.UpdateStateWithMeta(indexpb.JobState_JobStateFailed, failReason); updateErr != nil {
								log.Warn(ctx, "failed to update vector array index task state to Failed",
									mlog.String("failReason", failReason),
									mlog.Err(updateErr))
							}
							return
						}
						estimatedVectorArrayVectors = estimate.vectorCount
						if estimate.emptyOnStaleSchema {
							effectiveRows = 0
							log.Info(ctx, "vector array field binlog is absent on stale schema segment, treating as empty field",
								mlog.Int64("fieldID", f.GetFieldID()),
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
								mlog.Int64("fieldID", f.GetFieldID()),
								mlog.String("fieldName", f.GetName()),
								mlog.String("manifestPath", segment.GetManifestPath()))
						}
					}
					break
				}
			}
		}
	}
	minRowsToBuildIndex := Params.DataCoordCfg.MinSegmentNumRowsToEnableIndex.GetAsInt64()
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
	if isNoTrainIndex(indexType) || indexDataBelowThreshold {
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
		if err := it.UpdateStateWithMeta(indexpb.JobState_JobStateFinished, "fake finished index success"); err != nil {
			log.Warn(ctx, "failed to mark index task as finished", mlog.Err(err))
			return
		}
		return
	}

	// Create job request
	req, err := it.prepareJobRequest(ctx, segment, segIndex, indexParams, indexType)
	if err != nil {
		log.Warn(ctx, "failed to prepare job request", mlog.Err(err))
		return
	}

	// Update task version
	if err := it.UpdateTaskVersion(nodeID); err != nil {
		log.Warn(ctx, "failed to update task version", mlog.Err(err))
		return
	}

	defer func() {
		if err != nil {
			it.tryDropTaskOnWorker(cluster)
		}
	}()

	// Send request to worker
	if err = cluster.CreateIndex(nodeID, req); err != nil {
		log.Warn(ctx, "failed to send job to worker", mlog.Err(err))
		if metautil.IsSegmentRooted(req.GetIndexStorePathVersion()) && errors.Is(err, merr.ErrServiceUnimplemented) {
			if updateErr := it.UpdateStateWithMeta(indexpb.JobState_JobStateFailed, err.Error()); updateErr != nil {
				log.Warn(ctx, "failed to persist unsupported index task failure", mlog.Err(updateErr))
			}
		}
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

	// Update index parameters as needed
	params := indexParams
	if vecindexmgr.GetVecIndexMgrInstance().IsVecIndex(indexType) && Params.KnowhereConfig.Enable.GetAsBool() {
		var err error
		params, err = Params.KnowhereConfig.UpdateIndexParams(meta.GetIndexType(params), paramtable.BuildStage, params)
		if err != nil {
			return nil, merr.WrapErrServiceInternalErr(err, "failed to update index build params")
		}
	}

	if isDiskANNIndex(meta.GetIndexType(params)) || isAISAQIndex(meta.GetIndexType(params)) {
		var err error
		params, err = indexparams.UpdateDiskIndexBuildParams(Params, params)
		if err != nil {
			return nil, merr.WrapErrServiceInternalErr(err, "failed to append index build params")
		}
	}

	// Get collection info and field
	collectionInfo, err := it.handler.GetCollection(ctx, segment.GetCollectionID())
	if err != nil {
		return nil, merr.Wrap(err, "failed to get collection info")
	}

	schema := collectionInfo.Schema
	var field *schemapb.FieldSchema

	allFields := typeutil.GetAllFieldSchemas(schema)
	for _, f := range allFields {
		if f.FieldID == fieldID {
			field = f
			break
		}
	}

	if field == nil {
		return nil, merr.WrapErrFieldNotFound(fieldID)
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

	// Legacy layouts are assembled by C++; segment-rooted builds below carry
	// the complete prefix derived from the owning manifest, including legacy bases.
	// external_source is passed raw (AWS-form or Milvus-form). C++ indexbuilder
	// InjectExternalSpecProperties handles Tier-1/2 endpoint derivation + AWS-form swap.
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
		Manifest:                  segment.GetManifestPath(),
		ExternalSource:            schema.GetExternalSource(),
		ExternalSpec:              schema.GetExternalSpec(),
	}

	meta.WrapPluginContext(segment.GetCollectionID(), schema.GetProperties(), req)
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

			iso, isoErr := common.IsPartitionKeyIsolationPropEnabled(collectionInfo.Properties)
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
	ctx := context.TODO()
	log := mlog.With(mlog.Int64("taskID", it.BuildID), mlog.Int64("segmentID", it.SegmentID), mlog.Int64("nodeID", it.NodeID))

	// Check if task exists in meta
	segIndex, exist := it.indexMeta.GetIndexJob(it.BuildID)
	if !exist || segIndex == nil {
		log.Info(ctx, "index task has not exist in meta table, removing task")
		if it.tryDropTaskOnWorker(cluster) != nil {
			return
		}
		it.SetState(indexpb.JobState_JobStateNone, "index task has not exist in meta table")
		return
	}

	// The index or the segment may have been dropped while the task is in
	// flight. Abort it now instead of letting the worker finish useless work.
	if reason, dropped := it.droppedTargetReason(it.meta.GetSegment(ctx, segIndex.SegmentID), segIndex); dropped {
		log.Info(ctx, "index task target dropped while in progress, aborting", mlog.String("reason", reason))
		it.abortInflightTask(ctx, cluster, reason)
		return
	}

	results, err := cluster.QueryIndex(it.NodeID, &workerpb.QueryJobsRequest{
		ClusterID: Params.CommonCfg.ClusterPrefix.GetValue(),
		TaskIDs:   []UniqueID{it.BuildID},
	})
	if err != nil {
		log.Warn(ctx, "query index task result from worker failed", mlog.Err(err))
		it.dropAndResetTaskOnWorker(cluster, err.Error())
		return
	}

	// indexInfos length is always one.
	for _, info := range results.GetResults() {
		if info.GetBuildID() == it.BuildID {
			switch info.GetState() {
			case commonpb.IndexState_Finished, commonpb.IndexState_Failed:
				log.Info(ctx, "query task index info successfully",
					mlog.Int64("taskID", it.BuildID), mlog.String("result state", info.GetState().String()),
					mlog.String("failReason", info.GetFailReason()))
				if err := it.SetJobInfo(info); err != nil {
					// Leave the task InProgress: the worker keeps the result
					// until it is dropped, so the next query retries publication.
					log.Warn(ctx, "failed to record index task result", mlog.Err(err))
					return
				}
			case commonpb.IndexState_Retry, commonpb.IndexState_IndexStateNone:
				log.Info(ctx, "query task index info successfully",
					mlog.Int64("taskID", it.BuildID), mlog.String("result state", info.GetState().String()),
					mlog.String("failReason", info.GetFailReason()))
				it.dropAndResetTaskOnWorker(cluster, info.GetFailReason())
			}
			// inProgress or unissued, keep InProgress state
			return
		}
	}
	it.UpdateStateWithMeta(indexpb.JobState_JobStateInit, "index is not in info response")
	// Task not found in results will be return error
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
	if err := it.UpdateStateWithMeta(indexpb.JobState_JobStateFailed, reason); err != nil {
		mlog.Warn(ctx, "failed to persist aborted index task state, will retry",
			mlog.Int64("taskID", it.BuildID), mlog.String("reason", reason), mlog.Err(err))
	}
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

// globalLock serializes updatePartitionStats across concurrent index-build
// completions so the read-modify-write of the current partition-stats version
// cannot interleave and clobber each other.
var globalLock sync.Mutex

// updatePartitionStats updates partition stats if the current index was built
// on a segment that is the single/stats-compaction result of a
// clustering-compaction segment. In that case the clustering-compaction result
// segment was replaced by a new segment id, but the partition stats still point
// at the old id; rewrite the stats to the new id (and bump the version) so the
// clustering compaction policy keeps recognizing these rows as already
// clustered.
func (it *indexBuildTask) updatePartitionStats() error {
	globalLock.Lock()
	defer globalLock.Unlock()
	ctx := context.TODO()

	if it.partitionStatsMeta == nil {
		return nil
	}

	segment := it.meta.GetSegment(ctx, it.SegmentID)
	if segment == nil {
		mlog.Error(ctx, "could not find segment", mlog.Int64("segmentID", it.SegmentID))
		return merr.WrapErrSegmentNotFound(it.SegmentID)
	}
	if len(segment.GetCompactionFrom()) != 1 {
		return nil
	}
	compactedFromSegmentID := segment.GetCompactionFrom()[0]

	currentCCVersion := it.partitionStatsMeta.GetCurrentPartitionStatsVersion(
		segment.GetCollectionID(), segment.GetPartitionID(), segment.GetInsertChannel())
	if currentCCVersion == 0 {
		return nil
	}
	partitionStats := it.partitionStatsMeta.GetPartitionStats(
		segment.GetCollectionID(), segment.GetPartitionID(), segment.GetInsertChannel(), currentCCVersion)
	if partitionStats == nil {
		mlog.Error(ctx, "could not find current version partition stats", mlog.Int64("version", currentCCVersion))
		return merr.WrapErrServiceInternalMsg("could not find current version partition stats")
	}

	isCCSegment := false
	for _, segID := range partitionStats.GetSegmentIDs() {
		if segID == compactedFromSegmentID {
			isCCSegment = true
			break
		}
	}
	if !isCCSegment {
		return nil
	}

	mlog.Info(ctx, "updating partition stats meta after indexing",
		mlog.Int64("taskID", it.BuildID),
		mlog.Int64("sourceSegment", compactedFromSegmentID),
		mlog.Int64("targetSegment", it.SegmentID))

	// Rewrite the on-disk partition-stats snapshot: remap the clustering
	// compaction source segment to the new post-single-compaction segment and
	// write it under the next version.
	compactionTask := &datapb.CompactionTask{
		CollectionID: segment.GetCollectionID(),
		PartitionID:  segment.GetPartitionID(),
		Channel:      segment.GetInsertChannel(),
		PlanID:       partitionStats.GetAnalyzeTaskID(),
	}
	segmentMap := map[int64][]int64{compactedFromSegmentID: {it.SegmentID}}
	if err := regeneratePartitionStats(compactionTask, currentCCVersion, segmentMap, true); err != nil {
		return err
	}

	nextPartitionStatsSegments := make([]int64, len(partitionStats.GetSegmentIDs()))
	copy(nextPartitionStatsSegments, partitionStats.GetSegmentIDs())
	for i, segID := range nextPartitionStatsSegments {
		if segID != compactedFromSegmentID {
			continue
		}
		nextPartitionStatsSegments[i] = it.SegmentID
		nextPartitionStats := &datapb.PartitionStatsInfo{
			CollectionID:   partitionStats.GetCollectionID(),
			PartitionID:    partitionStats.GetPartitionID(),
			VChannel:       partitionStats.GetVChannel(),
			Version:        partitionStats.GetVersion() + 1,
			AnalyzeTaskID:  partitionStats.GetAnalyzeTaskID(),
			AnalyzeVersion: partitionStats.GetAnalyzeVersion(),
			SegmentIDs:     nextPartitionStatsSegments,
			CommitTime:     time.Now().Unix(),
		}
		// Persist the new stats info and bump the current-version pointer as a
		// single composite catalog write (info first, version pointer last as
		// the commit marker), matching CleanPartitionStatsInfo/completeTask.
		if err := it.partitionStatsMeta.SavePartitionStatsAndVersion(nextPartitionStats, nextPartitionStats.Version); err != nil {
			return merr.WrapErrClusteringCompactionMetaError("SavePartitionStatsAndVersion", err)
		}
		break
	}
	return nil
}

// getPartitionStatsSnapshot reads and deserializes the partition stats snapshot
// for the given version. Replicated here (instead of importing compaction/task)
// because compaction/task already imports this package.
func getPartitionStatsSnapshot(ctx context.Context, t *datapb.CompactionTask, version int64, cli storage.ChunkManager) (*storage.PartitionStatsSnapshot, string, error) {
	partitionStatsFile := path.Join(cli.RootPath(), common.PartitionStatsPath,
		metautil.JoinIDPath(t.GetCollectionID(), t.GetPartitionID()), t.GetChannel(),
		strconv.FormatInt(version, 10))
	value, err := cli.Read(ctx, partitionStatsFile)
	if err != nil {
		mlog.Warn(context.TODO(), "read partition stats file failed", mlog.Int64("planID", t.GetPlanID()), mlog.Err(err))
		return nil, "", err
	}
	partitionStats, err := storage.DeserializePartitionsStatsSnapshot(value)
	if err != nil {
		mlog.Warn(context.TODO(), "deserialize partition stats failed", mlog.Int64("planID", t.GetPlanID()), mlog.Err(err))
		return nil, "", err
	}
	return partitionStats, partitionStatsFile, nil
}

// regeneratePartitionStats rewrites a partition stats snapshot, remapping the
// given from->to segment ids and (optionally) bumping the version, then writes
// it back. Replicated here for the same import-cycle reason as above.
func regeneratePartitionStats(t *datapb.CompactionTask, version int64, tmpToResultSegments map[int64][]int64, increaseVersion bool) error {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	chunkManagerFactory := storage.NewChunkManagerFactoryWithParam(Params)
	cli, err := chunkManagerFactory.NewPersistentStorageChunkManager(ctx)
	if err != nil {
		mlog.Error(context.TODO(), "chunk manager init failed", mlog.Err(err))
		return err
	}
	partitionStats, partitionStatsFile, err := getPartitionStatsSnapshot(ctx, t, version, cli)
	if err != nil {
		mlog.Warn(context.TODO(), "deserialize partition stats failed", mlog.Int64("version", version), mlog.Err(err))
		return err
	}
	for from, to := range tmpToResultSegments {
		stats := partitionStats.SegmentStats[from]
		for _, toID := range to {
			partitionStats.SegmentStats[toID] = stats
		}
		delete(partitionStats.SegmentStats, from)
	}
	if increaseVersion {
		partitionStats.Version++
		partitionStatsFile = path.Join(cli.RootPath(), common.PartitionStatsPath,
			metautil.JoinIDPath(t.GetCollectionID(), t.GetPartitionID()), t.GetChannel(),
			strconv.FormatInt(version+1, 10))
	}
	partitionStatsBytes, err := storage.SerializePartitionStatsSnapshot(partitionStats)
	if err != nil {
		mlog.Warn(context.TODO(), "serialize partition stats failed", mlog.Int64("planID", t.GetPlanID()), mlog.Err(err))
		return err
	}
	if err = cli.Write(ctx, partitionStatsFile, partitionStatsBytes); err != nil {
		mlog.Warn(context.TODO(), "save partition stats file failed", mlog.Int64("planID", t.GetPlanID()),
			mlog.String("path", partitionStatsFile), mlog.Err(err))
		return err
	}
	return nil
}
