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

package datacoord

import (
	"context"
	"slices"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/util/indexparamcheck"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// AcquireNoRawDataFreezeFence drains background producers before checking readiness.
// The caller holds the collection broadcast lock and releases the fence after the WAL ack.
func (s *Server) AcquireNoRawDataFreezeFence(ctx context.Context, collectionID int64) (func(), error) {
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return nil, err
	}
	if s.meta == nil || s.indexMeta == nil || s.externalCollectionRefreshManager == nil {
		return nil, merr.WrapErrServiceNotReadyMsg("collection %d no-raw-data freeze metadata is unavailable", collectionID)
	}
	release := s.meta.FreezeGate.AcquireFreezeFence(collectionID)
	if err := s.validateNoRawDataFreeze(ctx, collectionID); err != nil {
		release()
		return nil, err
	}
	return release, nil
}

func (s *Server) validateNoRawDataFreeze(ctx context.Context, collectionID int64) error {
	collection := s.meta.GetCollection(collectionID)
	if !collection.IsCreated() || collection.Schema == nil {
		return merr.WrapErrServiceNotReadyMsg("collection %d schema is unavailable for freezing", collectionID)
	}
	if !typeutil.IsExternalCollectionNoRawDataMode(collection.Schema) {
		return merr.WrapErrParameterInvalidMsg("collection %d does not have no-raw-data mode enabled", collectionID)
	}
	if job := s.externalCollectionRefreshManager.GetActiveJobByCollectionID(collectionID); job != nil {
		return merr.WrapErrServiceNotReadyMsg("collection %d refresh job %d is still active; wait for refresh to finish before freezing", collectionID, job.GetJobId())
	}
	if pendingJobID, pending := s.externalCollectionRefreshManager.HasPendingSchemaPublish(
		collectionID,
		collection.Schema.GetExternalSource(),
		collection.Schema.GetExternalSpec(),
	); pending {
		return merr.WrapErrServiceNotReadyMsg(
			"collection %d refresh job %d external schema update is still pending; wait before freezing",
			collectionID, pendingJobID,
		)
	}
	for _, group := range s.meta.GetSegmentChangeGroupsByCollection(ctx, collectionID) {
		if group.State == model.SegmentChangeStateStaged || group.State == model.SegmentChangeStateReady {
			return merr.WrapErrServiceNotReadyMsg("collection %d segment change group %d is not published yet", collectionID, group.GroupID)
		}
	}

	return s.validateNoRawDataSegmentsReady(ctx, collection, 0)
}

// ValidateNoRawDataSegmentsReady verifies that every visible flushed segment of
// collectionID carries all required index and stats artifacts for serving
// without raw Parquet files.
func (s *Server) ValidateNoRawDataSegmentsReady(ctx context.Context, collectionID int64) error {
	return s.ValidateNoRawDataRefreshReady(ctx, collectionID, 0)
}

// ValidateNoRawDataRefreshReady checks all artifacts for the target generation.
func (s *Server) ValidateNoRawDataRefreshReady(ctx context.Context, collectionID, candidateJobID int64) error {
	if s.meta == nil || s.indexMeta == nil {
		return merr.WrapErrServiceNotReadyMsg("collection %d no-raw-data freeze metadata is unavailable", collectionID)
	}
	collection := s.meta.GetCollection(collectionID)
	if (!collection.IsCreated() || collection.Schema == nil) && s.handler != nil {
		var err error
		collection, err = s.handler.GetCollection(ctx, collectionID)
		if err != nil {
			return merr.Wrapf(err, "failed to load collection %d schema for no-raw-data readiness check", collectionID)
		}
	}
	if !collection.IsCreated() || collection.Schema == nil {
		return merr.WrapErrCollectionNotFound(collectionID)
	}
	if !typeutil.IsExternalCollectionNoRawDataMode(collection.Schema) {
		return merr.WrapErrParameterInvalidMsg("collection %d does not have no-raw-data mode enabled", collectionID)
	}
	return s.validateNoRawDataSegmentsReady(ctx, collection, candidateJobID)
}

func (s *Server) validateNoRawDataSegmentsReady(ctx context.Context, collection *meta.CollectionInfo, candidateJobID int64) error {
	collectionID := collection.ID

	segments := s.meta.GetSegmentsOfCollection(ctx, collectionID)
	nonempty := make([]*meta.SegmentInfo, 0, len(segments))
	var totalRows int64
	for _, seg := range segments {
		if seg == nil || !meta.IsFlushed(seg) {
			continue
		}
		if owner := seg.GetPendingFrozenRefreshJobId(); candidateJobID != 0 && owner != 0 && owner != candidateJobID {
			return merr.WrapErrDataIntegrityMsg("collection %d segment %d belongs to frozen refresh %d, expected %d", collectionID, seg.GetID(), owner, candidateJobID)
		}
		if seg.GetLevel() == datapb.SegmentLevel_L0 || !meta.InFrozenRefreshGeneration(seg, candidateJobID) {
			continue
		}
		if seg.GetNumOfRows() <= 0 {
			return merr.WrapErrDataIntegrityMsg("no-raw-data collection %d segment %d has non-positive row count %d", collectionID, seg.GetID(), seg.GetNumOfRows())
		}
		nonempty = append(nonempty, seg)
		totalRows += seg.GetNumOfRows()
	}
	if len(nonempty) == 0 || totalRows == 0 {
		return merr.WrapErrParameterInvalidMsg("no-raw-data collection %d has zero rows; refresh non-empty data before freezing", collectionID)
	}

	indexes := s.indexMeta.GetIndexesForCollection(collectionID, "")
	activeIndexes := make([]*model.Index, 0, len(indexes))
	byField := make(map[int64][]*model.Index, len(indexes))
	for _, def := range indexes {
		if def == nil || def.IsDeleted {
			continue
		}
		activeIndexes = append(activeIndexes, def)
		byField[def.FieldID] = append(byField[def.FieldID], def)
	}

	// Every vector field must have an admitted ANN index definition.
	required := indexparamcheck.ResolveNoRawDataRequiredArtifacts(collection.Schema)
	requiredANN := make(map[int64]int64)
	for _, field := range required.ANNFields {
		defs := byField[field.GetFieldID()]
		if len(defs) == 0 {
			return merr.WrapErrParameterInvalidMsg("no-raw-data collection %d vector field %q requires an ANN index before freezing", collectionID, field.GetName())
		}
		for _, def := range defs {
			if err := indexparamcheck.ValidateNoRawDataIndexDefinition(collection.Schema, field, def.IndexParams, def.TypeParams); err != nil {
				return merr.Wrapf(err, "collection %d field %q index %d", collectionID, field.GetName(), def.IndexID)
			}
			requiredANN[def.IndexID] = field.GetFieldID()
		}
	}

	// Entity TTL (`ttl_field`) requires a visible STL_SORT scalar index so
	// QueryNode evaluates `ttl_field IS NULL OR ttl_field > now` purely from
	// persisted index artifacts without reading deleted external Parquet files.
	requiredTTLScalar := make(map[int64]int64)
	if required.HasTTLField {
		if required.TTLField.GetDataType() != schemapb.DataType_Timestamptz {
			return merr.WrapErrParameterInvalidMsg(
				"no-raw-data collection %d ttl_field %q must reference a TIMESTAMPTZ field",
				collectionID, required.TTLFieldName,
			)
		}
		for _, def := range byField[required.TTLFieldID] {
			if indexparamcheck.IsEligibleNoRawDataTTLIndex(def.IndexParams, def.TypeParams) {
				requiredTTLScalar[def.IndexID] = required.TTLFieldID
			}
		}
		if len(requiredTTLScalar) == 0 {
			return merr.WrapErrParameterInvalidMsg(
				"no-raw-data collection %d ttl_field %q requires a visible STL_SORT scalar index before freezing",
				collectionID, required.TTLFieldName,
			)
		}
	}

	// Every active index (required vector ANN indexes, required ttl_field
	// scalar indexes, and any other user-created scalar indexes), every
	// enable_match text index, and enabled JSON key stats must finish on every
	// live segment so workers never need to read deleted source Parquet files
	// after freeze.
	jsonStatsEnabled := meta.IsJSONKeyStatsEnabled()
	for _, seg := range nonempty {
		segmentID := seg.GetID()
		newest := make(map[int64]*model.SegmentIndexSummary, len(activeIndexes))
		for _, summary := range s.indexMeta.GetAllSegmentIndexSummaries(segmentID) {
			if summary.CollectionID != collectionID || summary.SegmentID != segmentID || summary.PartitionID != seg.GetPartitionID() {
				continue
			}
			if prev := newest[summary.IndexID]; summary.BuildID > 0 && (prev == nil || summary.BuildID > prev.BuildID) {
				newest[summary.IndexID] = summary
			}
		}

		checkRequiredBuild := func(def *model.Index, fieldID int64, kind string, validType func(string) bool) error {
			build := newest[def.IndexID]
			if build == nil || build.IsDeleted {
				return merr.WrapErrServiceNotReadyMsg(
					"collection %d segment %d %s index %d (%s) is not built yet",
					collectionID, segmentID, kind, def.IndexID, def.IndexName,
				)
			}
			if build.IndexState == commonpb.IndexState_Failed {
				reason := s.indexMeta.GetSegmentIndexState(collectionID, segmentID, def.IndexID).GetFailReason()
				if reason != "" {
					return merr.WrapErrIndexBuildFailedMsg(
						"collection %d segment %d %s index %d (%s) build %d failed: %s",
						collectionID, segmentID, kind, def.IndexID, def.IndexName, build.BuildID, reason,
					)
				}
				return merr.WrapErrIndexBuildFailedMsg(
					"collection %d segment %d %s index %d (%s) build %d failed",
					collectionID, segmentID, kind, def.IndexID, def.IndexName, build.BuildID,
				)
			}
			if build.IndexState != commonpb.IndexState_Finished {
				return merr.WrapErrServiceNotReadyMsg(
					"collection %d segment %d %s index %d (%s) is still building (state=%s)",
					collectionID, segmentID, kind, def.IndexID, def.IndexName, build.IndexState.String(),
				)
			}
			if !validType(build.IndexType) {
				return merr.WrapErrIndexNotSupported(build.IndexType, "unsupported actual no-raw-data "+kind+" build type")
			}
			if !build.HasArtifact {
				return merr.WrapErrDataIntegrityMsg(
					"collection %d segment %d %s index %d (%s) build %d finished without index artifacts",
					collectionID, segmentID, kind, def.IndexID, def.IndexName, build.BuildID,
				)
			}
			slotBuildID := s.indexMeta.GetSegmentIndexSlotBuildID(segmentID, def.IndexID)
			if slotBuildID != build.BuildID {
				liveSeg := s.meta.GetSegment(ctx, segmentID)
				if liveSeg == nil {
					liveSeg = seg
				}
				currentSummary := slotBuildID == 0 && s.indexMeta.UsesSegmentSummaries() && slices.ContainsFunc(liveSeg.GetIndexSummaries(), func(summary *datapb.SegmentIndexSummary) bool {
					return summary.GetFieldId() == fieldID && summary.GetIndexId() == def.IndexID && summary.GetBuildId() == build.BuildID
				})
				if !currentSummary {
					return merr.WrapErrServiceNotReadyMsg(
						"collection %d segment %d %s index %d (%s) build %d is no longer current",
						collectionID, segmentID, kind, def.IndexID, def.IndexName, build.BuildID,
					)
				}
			}
			return nil
		}

		for _, def := range activeIndexes {
			if fieldID, isANN := requiredANN[def.IndexID]; isANN {
				if err := checkRequiredBuild(def, fieldID, "ANN", indexparamcheck.IsNoRawDataANNIndexType); err != nil {
					return err
				}
				continue
			}
			if fieldID, isTTL := requiredTTLScalar[def.IndexID]; isTTL {
				if err := checkRequiredBuild(def, fieldID, "TTL scalar", indexparamcheck.IsNoRawDataTTLScalarIndexType); err != nil {
					return err
				}
				continue
			}

			state := s.indexMeta.GetSegmentIndexState(collectionID, segmentID, def.IndexID)
			switch state.GetState() {
			case commonpb.IndexState_Finished:
			case commonpb.IndexState_Failed:
				return merr.WrapErrIndexBuildFailedMsg(
					"collection %d segment %d index %d (%s) failed: %s",
					collectionID, segmentID, def.IndexID, def.IndexName, state.GetFailReason(),
				)
			default:
				return merr.WrapErrServiceNotReadyMsg(
					"collection %d segment %d index %d (%s) is not finished yet (state=%s)",
					collectionID, segmentID, def.IndexID, def.IndexName, state.GetState().String(),
				)
			}
		}

		if err := s.checkStatsSubJobForFreeze(collectionID, segmentID, indexpb.StatsSubJob_TextIndexJob, len(required.TextMatchFieldIDs) > 0); err != nil {
			return err
		}
		for _, field := range required.TextMatchFields {
			textStats := seg.GetTextStatsLogs()[field.GetFieldID()]
			if textStats == nil || len(textStats.GetFiles()) == 0 {
				return merr.WrapErrServiceNotReadyMsg(
					"collection %d segment %d text index for field %q is not built yet",
					collectionID, segmentID, field.GetName(),
				)
			}
		}

		requireJSONStats := jsonStatsEnabled && len(required.JSONFieldIDs) > 0 && meta.CanBuildExternalJSONKeyIndex(seg)
		if err := s.checkStatsSubJobForFreeze(collectionID, segmentID, indexpb.StatsSubJob_JsonKeyIndexJob, requireJSONStats); err != nil {
			return err
		}
		if requireJSONStats && meta.NeedDoJSONKeyIndex(seg, required.JSONFieldIDs, true) {
			return merr.WrapErrServiceNotReadyMsg(
				"collection %d segment %d json key stats are not built yet; wait before freezing",
				collectionID, segmentID,
			)
		}
	}

	if candidateJobID != 0 || s.dataViewManager == nil {
		return nil
	}
	return s.recomputeFrozenDataView(ctx, collectionID)
}

func (s *Server) recomputeFrozenDataView(ctx context.Context, collectionID int64) error {
	if s.dataViewManager == nil {
		return nil
	}
	version, err := s.dataViewManager.RecomputeNow(ctx, collectionID, s.meta.LoadableProjection)
	if err != nil {
		return merr.Wrap(err, "reconcile frozen collection DataView")
	}
	if version == nil {
		if s.collectionDropped != nil {
			dropped, err := s.collectionDropped(ctx, collectionID)
			if err != nil {
				return err
			}
			if dropped {
				return merr.WrapErrCollectionNotFound(collectionID)
			}
		}
		return merr.WrapErrServiceNotReadyMsg("collection %d DataView is not initialized yet", collectionID)
	}

	return nil
}

func (s *Server) checkStatsSubJobForFreeze(collectionID, segmentID int64, subJob indexpb.StatsSubJob, required bool) error {
	if s.statsTaskMeta == nil {
		return nil
	}
	state := s.statsTaskMeta.GetStatsTaskStateBySegmentID(segmentID, subJob)
	if state == indexpb.JobState_JobStateNone || state == indexpb.JobState_JobStateFinished {
		return nil
	}
	t := s.statsTaskMeta.GetStatsTaskBySegmentID(segmentID, subJob)
	switch t.GetState() {
	case indexpb.JobState_JobStateInit, indexpb.JobState_JobStateInProgress, indexpb.JobState_JobStateRetry:
		return merr.WrapErrServiceNotReadyMsg("collection %d segment %d %s task %d is still active (state=%s)", collectionID, segmentID, subJob, t.GetTaskID(), t.GetState())
	case indexpb.JobState_JobStateFailed:
		if required {
			return merr.WrapErrIndexBuildFailedMsg("collection %d segment %d %s task %d failed: %s", collectionID, segmentID, subJob, t.GetTaskID(), t.GetFailReason())
		}
	}
	return nil
}
