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
	"fmt"
	"math"
	"slices"
	"sort"
	"strings"

	"github.com/cockroachdb/errors"
	"github.com/samber/lo"
	"golang.org/x/sync/errgroup"
	"golang.org/x/time/rate"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/analyze"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/internal/util/clustering"
	"github.com/milvus-io/milvus/internal/util/indexparamcheck"
	typeutil2 "github.com/milvus-io/milvus/internal/util/typeutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/indexparams"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// serverID return the session serverID
func (s *Server) serverID() int64 {
	if s.session != nil {
		return s.session.GetServerID()
	}
	// return 0 if no session exist, only for UT
	return 0
}

func (s *Server) getSchema(ctx context.Context, collID int64) (*schemapb.CollectionSchema, error) {
	coll, err := s.meta.GetCollectionOrNotFound(collID)
	if err != nil {
		return nil, err
	}
	return coll.Schema, nil
}

func FieldExists(schema *schemapb.CollectionSchema, fieldID int64) bool {
	for _, f := range schema.Fields {
		if f.FieldID == fieldID {
			return true
		}
	}
	for _, structField := range schema.StructArrayFields {
		for _, f := range structField.Fields {
			if f.FieldID == fieldID {
				return true
			}
		}
	}
	return false
}

func setIndexParam(indexParams []*commonpb.KeyValuePair, key, value string) {
	for _, p := range indexParams {
		if p.Key == key {
			p.Value = value
		}
	}
}

// segmentIndexParams returns indexParams followed by typeParams, with every
// index_type pair set to indexType when indexType is not empty. The inputs
// are IndexMeta's shared, read-only lists, so the result is a new list and
// an overridden pair is a new element.
func segmentIndexParams(indexParams, typeParams []*commonpb.KeyValuePair, indexType string) []*commonpb.KeyValuePair {
	params := slices.Concat(indexParams, typeParams)
	if indexType == "" {
		return params
	}
	for i, p := range params {
		if p.GetKey() == common.IndexTypeKey && p.GetValue() != indexType {
			params[i] = &commonpb.KeyValuePair{Key: p.GetKey(), Value: indexType}
		}
	}
	return params
}

func createIndexSuccessStatus(indexName string, isJSON bool, indexParams []*commonpb.KeyValuePair) *commonpb.Status {
	status := merr.Success()
	if indexName != "" {
		status.ExtraInfo = map[string]string{common.IndexNameKey: indexName}
	}
	if isJSON && indexparams.IsJSONFlatIndex(schemapb.DataType_JSON, indexParams) {
		status.Reason = indexparams.JSONFlatIndexDeprecationReason
	}
	return status
}

// CreateIndex create an index on collection.
// Index building is asynchronous, so when an index building request comes, an IndexID is assigned to the task and
// will get all flushed segments from DataCoord and record tasks with these segments. The background process
// indexBuilder will find this task and assign it to DataNode for execution.
func (s *Server) CreateIndex(ctx context.Context, req *indexpb.CreateIndexRequest) (*commonpb.Status, error) {
	mlog.Info(ctx, "receive CreateIndex request",
		mlog.String("IndexName", req.GetIndexName()), mlog.Int64("fieldID", req.GetFieldID()),
		mlog.Any("TypeParams", req.GetTypeParams()),
		mlog.Any("IndexParams", req.GetIndexParams()),
		mlog.Any("UserIndexParams", req.GetUserIndexParams()),
	)

	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		mlog.Warn(ctx, msgDataCoordIsUnhealthy(paramtable.GetNodeID()), mlog.Err(err))
		return merr.Status(err), nil
	}
	metrics.IndexRequestCounter.WithLabelValues(metrics.TotalLabel).Inc()

	// Create a new broadcaster for the collection.
	broadcaster, err := s.ddl.StartBroadcastWithCollectionID(ctx, req.GetCollectionID())
	if err != nil {
		return merr.Status(err), nil
	}
	defer broadcaster.Close()

	coll, err := s.meta.GetCollectionOrNotFound(req.GetCollectionID())
	if err != nil {
		return merr.Status(err), nil
	}
	schema := coll.Schema

	field := typeutil.GetField(schema, req.GetFieldID())
	if field == nil {
		return merr.Status(merr.WrapErrFieldNotFound(req.GetFieldID())), nil
	}
	fieldType := field.GetDataType()
	isVector := typeutil.IsVectorType(fieldType)

	if indexType := common.GetIndexType(req.GetIndexParams()); indexType != "" {
		if _, err := indexparamcheck.GetIndexCheckerMgrInstance().GetChecker(indexType); err != nil {
			mlog.Warn(ctx, "invalid index type in CreateIndex", mlog.String("indexType", indexType), mlog.Err(err))
			metrics.IndexRequestCounter.WithLabelValues(metrics.FailLabel).Inc()
			return merr.Status(err), nil
		}
	}

	isPKIndexType := common.GetIndexType(req.GetIndexParams()) == common.KVIndexType
	if isPKIndexType {
		if err := s.checkPKIndexCreateRequest(coll, req); err != nil {
			mlog.Warn(ctx, "primary key index request is invalid", mlog.FieldCollectionID(req.GetCollectionID()), mlog.Err(err))
			metrics.IndexRequestCounter.WithLabelValues(metrics.FailLabel).Inc()
			return merr.Status(err), nil
		}
		// Canonicalize valid boolean spellings (e.g. "TRUE", "1") to "true".
		setIndexParam(req.GetIndexParams(), common.IndexUniqueKey, "true")
	}

	if err := index.CheckOrdinaryArraySortIndex(field, common.GetIndexType(req.GetIndexParams()), s.indexEngineVersionManager); err != nil {
		if !req.GetIsAutoIndex() {
			return merr.Status(err), nil
		}
		mlog.Info(ctx, "downgrading ARRAY AutoIndex to INVERTED",
			mlog.FieldCollectionID(req.GetCollectionID()), mlog.FieldFieldID(req.GetFieldID()),
			mlog.String("requestedType", common.GetIndexType(req.GetIndexParams())), mlog.Err(err))
		setIndexParam(req.GetIndexParams(), common.IndexTypeKey, indexparamcheck.IndexINVERTED)
	}

	isJSON := typeutil.IsJSONType(fieldType)
	if isJSON {
		// check json_path and json_cast_type exist
		jsonPath, err := index.GetIndexParam(req.GetIndexParams(), common.JSONPathKey)
		if err != nil {
			mlog.Warn(ctx, "get json path failed", mlog.Err(err))
			return merr.Status(err), nil
		}
		castType, err := index.GetIndexParam(req.GetIndexParams(), common.JSONCastTypeKey)
		if err != nil {
			mlog.Warn(ctx, "get json cast type failed", mlog.Err(err))
			return merr.Status(err), nil
		}

		nestedPath, err := typeutil2.ParseAndVerifyNestedPath(jsonPath, schema, req.GetFieldID())
		if err != nil {
			mlog.Error(ctx, "parse nested path failed", mlog.Err(err))
			return merr.Status(err), nil
		}
		// set nested path as json path
		setIndexParam(req.GetIndexParams(), common.JSONPathKey, nestedPath)

		// JSON path index on STL_SORT, BITMAP, HYBRID requires scalar index
		// engine version >= the existing scalar/packed-array format threshold.
		//
		// For AutoIndex requests, transparently downgrade the requested type
		// to INVERTED if the cluster version is too low — this keeps AutoIndex
		// creating *some* usable index during rolling upgrade instead of
		// failing outright. For explicit user requests, return an error.
		indexType := common.GetIndexType(req.GetIndexParams())
		if err := index.CheckJSONArrayIndexEnabled(indexType, castType); err != nil {
			if !req.GetIsAutoIndex() {
				return merr.Status(err), nil
			}
			mlog.Info(ctx, "downgrading JSON ARRAY AutoIndex to INVERTED because the software upgrade gate is closed",
				mlog.FieldCollectionID(req.GetCollectionID()), mlog.FieldFieldID(req.GetFieldID()),
				mlog.String("requestedType", indexType), mlog.Err(err))
			indexType = indexparamcheck.IndexINVERTED
			setIndexParam(req.GetIndexParams(), common.IndexTypeKey, indexType)
		}
		if indexType == indexparamcheck.IndexSTLSORT ||
			indexType == indexparamcheck.IndexBitmap ||
			indexType == indexparamcheck.IndexHybrid {
			resolved := s.indexEngineVersionManager.ResolveScalarIndexVersion()
			required := index.RequiredJSONPathIndexVersion(indexType, castType)
			if resolved < required {
				if req.GetIsAutoIndex() {
					mlog.Info(ctx, "downgrading JSON AutoIndex to INVERTED because cluster scalar index version is too low",
						mlog.String("requestedType", indexType),
						mlog.Int32("resolvedVersion", resolved),
						mlog.Int32("requiredVersion", required))
					setIndexParam(req.GetIndexParams(), common.IndexTypeKey, indexparamcheck.IndexINVERTED)
				} else {
					err := merr.WrapErrParameterInvalidMsg(
						"JSON path index with %s requires scalar index engine version >= %d, current resolved version: %d",
						indexType, required, resolved)
					mlog.Warn(ctx, "scalar index engine version too low for JSON path index", mlog.Err(err))
					return merr.Status(err), nil
				}
			}
		}
	}

	// FMINDEX version gate — shared with snapshot restore via
	// checkFMIndexEngineVersion so neither path can create an FMINDEX segment the
	// cluster's QueryNodes cannot load yet.
	if common.GetIndexType(req.GetIndexParams()) == indexparamcheck.IndexFMINDEX {
		resolved := s.indexEngineVersionManager.ResolveScalarIndexVersion()
		if err := index.CheckFMIndexEngineVersion(req.GetIndexParams(), resolved); err != nil {
			mlog.Warn(ctx, "scalar index engine version too low for FMINDEX", mlog.Err(err))
			return merr.Status(err), nil
		}
	}

	if field.GetDataType() == schemapb.DataType_Array && typeutil.IsNativeListArrayField(field) {
		resolved := s.indexEngineVersionManager.ResolveScalarIndexVersion()
		if err := index.CheckArrayIndexSupport(field, resolved); err != nil {
			mlog.Warn(ctx, "unsupported ARRAY index",
				mlog.String("fieldName", field.GetName()), mlog.Err(err))
			return merr.Status(err), nil
		}
	}

	if req.GetPreserveIndexId() && req.GetIndexId() <= 0 {
		mlog.Warn(ctx, "invalid index ID provided for preserve",
			mlog.Int64("indexID", req.GetIndexId()))
		metrics.IndexRequestCounter.WithLabelValues(metrics.FailLabel).Inc()
		return merr.Status(merr.WrapErrParameterInvalidMsg("index_id must be positive when preserve_index_id is true")), nil
	}

	// Exclude mmap.enabled and warmup from field typeParams because they conflict with index-level params.
	typeParams := index.DeleteParams(req.GetTypeParams(), []string{common.MmapEnabledKey, common.WarmupKey})
	idx := &model.Index{
		CollectionID:    req.GetCollectionID(),
		FieldID:         req.GetFieldID(),
		IndexName:       req.GetIndexName(),
		TypeParams:      typeParams,
		IndexParams:     req.GetIndexParams(),
		CreateTime:      req.GetTimestamp(),
		IsAutoIndex:     req.GetIsAutoIndex(),
		UserIndexParams: req.GetUserIndexParams(),
	}
	// Validate index params before planning so idempotent retries cannot silently drop invalid params.
	if err := indexparamcheck.ValidateIndexParams(idx, isVector); err != nil {
		mlog.Warn(ctx, "invalid index params in CreateIndex", mlog.Err(err))
		metrics.IndexRequestCounter.WithLabelValues(metrics.FailLabel).Inc()
		return merr.Status(err), nil
	}
	if err := s.validateClusteringSnapshotIndexCompatibility(
		ctx,
		coll,
		field,
		isVector,
		req.GetIsAutoIndex(),
		req.GetUserAutoindexMetricTypeSpecified(),
		req.GetIndexParams(),
	); err != nil {
		mlog.Warn(ctx, "incompatible index params for immutable cluster stats snapshot in CreateIndex",
			mlog.FieldCollectionID(req.GetCollectionID()),
			mlog.FieldFieldID(req.GetFieldID()),
			mlog.Err(err))
		metrics.IndexRequestCounter.WithLabelValues(metrics.FailLabel).Inc()
		return merr.Status(err), nil
	}

	defaultBaseName := field.GetName()
	if isJSON {
		jsonPath, _ := index.GetIndexParam(req.GetIndexParams(), common.JSONPathKey)
		defaultBaseName += jsonPath
	}

	_, resolvedName, err := s.indexMeta.PlanCreateIndex(ctx, req, defaultBaseName, isVector, isJSON)
	if err != nil {
		if errors.Is(err, index.ErrIndexOperationIgnored) {
			mlog.Info(ctx, "index already exists",
				mlog.FieldCollectionID(req.GetCollectionID()),
				mlog.FieldFieldID(req.GetFieldID()),
				mlog.String("indexName", resolvedName))
			metrics.IndexRequestCounter.WithLabelValues(metrics.SuccessLabel).Inc()
			return createIndexSuccessStatus(resolvedName, isJSON, req.GetIndexParams()), nil
		}
		mlog.Warn(ctx, "plan create index failed",
			mlog.FieldCollectionID(req.GetCollectionID()),
			mlog.FieldFieldID(req.GetFieldID()),
			mlog.String("indexName", req.GetIndexName()),
			mlog.Err(err))
		metrics.IndexRequestCounter.WithLabelValues(metrics.FailLabel).Inc()
		return merr.Status(err), nil
	}
	req.IndexName = resolvedName
	idx.IndexName = resolvedName

	// Run creation preconditions (switch, streaming node versions, empty
	// collection) AFTER PlanCreateIndex so idempotent re-sends of an already
	// existing KV index succeed even after data has been written.
	if isPKIndexType {
		if err := s.checkPKIndexCreatePreconditions(ctx, req); err != nil {
			mlog.Warn(ctx, "primary key index can not be created", mlog.FieldCollectionID(req.GetCollectionID()), mlog.Err(err))
			metrics.IndexRequestCounter.WithLabelValues(metrics.FailLabel).Inc()
			return merr.Status(err), nil
		}
	}

	// Allocate or use provided index ID
	var indexID int64
	if req.GetPreserveIndexId() {
		// For snapshot restore: use provided index ID instead of allocating a new one
		indexID = req.GetIndexId()
		mlog.Info(ctx, "using preserved index ID for snapshot restore",
			mlog.Int64("indexID", indexID))
	} else {
		if indexID, err = s.allocator.AllocID(ctx); err != nil {
			mlog.Warn(ctx, "failed to alloc indexID", mlog.Err(err))
			metrics.IndexRequestCounter.WithLabelValues(metrics.FailLabel).Inc()
			return merr.Status(err), nil
		}
	}
	idx.IndexID = indexID

	builder := message.NewCreateIndexMessageBuilderV2().
		WithHeader(&message.CreateIndexMessageHeader{
			DbId:         coll.DatabaseID,
			CollectionId: req.GetCollectionID(),
			FieldId:      req.GetFieldID(),
			IndexId:      indexID,
			IndexName:    req.GetIndexName(),
			IndexType:    common.GetIndexType(idx.IndexParams),
		}).
		WithBody(&message.CreateIndexMessageBody{
			FieldIndex: model.MarshalIndexModel(idx),
		})
	var msg message.BroadcastMutableMessage
	if isPKIndexType {
		// Each streaming node decides at the position of the CreateIndex on
		// its vchannel whether the vchannel is empty, and acks the decision
		// after its observe applied the message.
		msg = builder.WithBroadcast(coll.VChannelNames, message.OptBuildBroadcastAckSyncUp()).MustBuildBroadcast()
	} else {
		msg = builder.WithControlChannelBroadcast().MustBuildBroadcast()
	}
	broadcastRes, err := broadcaster.Broadcast(ctx, msg)
	if err != nil {
		mlog.Error(ctx, "CreateIndex fail", mlog.Err(err))
		metrics.IndexRequestCounter.WithLabelValues(metrics.FailLabel).Inc()
		return merr.Status(err), nil
	}
	if isPKIndexType {
		// Derive the RPC result directly from the broadcast acks (same rule as
		// the callback) so fast compensating DropIndex + physical GC cannot hide
		// a Failed state.
		if err := s.pkIndexCreateResult(req.GetCollectionID(), indexID, broadcastRes); err != nil {
			mlog.Warn(ctx, "primary key index creation failed", mlog.FieldCollectionID(req.GetCollectionID()), mlog.Err(err))
			metrics.IndexRequestCounter.WithLabelValues(metrics.FailLabel).Inc()
			return merr.Status(err), nil
		}
	}
	mlog.Info(ctx, "CreateIndex successfully",
		mlog.String("IndexName", idx.IndexName), mlog.Int64("fieldID", idx.FieldID),
		mlog.Int64("IndexID", idx.IndexID))
	metrics.IndexRequestCounter.WithLabelValues(metrics.SuccessLabel).Inc()
	return createIndexSuccessStatus(idx.IndexName, isJSON, req.GetIndexParams()), nil
}

// sortParamsByKey sorts each of lists by key in place. AlterIndex rebuilds
// param lists from maps, in random order; sorted, equal param sets become
// equal lists, which IndexMeta then shares as one canonical list. Each list
// must be newly built, never one of IndexMeta's shared lists.
func sortParamsByKey(lists ...[]*commonpb.KeyValuePair) {
	for _, list := range lists {
		slices.SortFunc(list, func(a, b *commonpb.KeyValuePair) int {
			return strings.Compare(a.GetKey(), b.GetKey())
		})
	}
}

// validateClusteringSnapshotIndexCompatibility enforces C-GIDX-06: vector clustering key
// fields require an explicit metric_type from the first CreateIndex (before V=1), and once
// a ClusterStatsSnapshot is published (or in flight, including on legacy implicit clustering
// key collections) its metric_type is immutable.
func (s *Server) validateClusteringSnapshotIndexCompatibility(
	ctx context.Context,
	coll *meta.CollectionInfo,
	field *schemapb.FieldSchema,
	isVector bool,
	isAutoIndex bool,
	userAutoIndexMetricSpecified bool,
	indexParams []*commonpb.KeyValuePair,
) error {
	if !isVector || coll == nil || coll.Schema == nil || field == nil {
		return nil
	}
	ckField := clustering.GetClusteringKeyField(coll.Schema)
	isExplicitClusteringKey := ckField != nil && ckField.GetFieldID() == field.GetFieldID()

	hasImmutableSnapshot, expectedMetric, err := s.resolveLockedClusteringVectorMetric(ctx, coll.ID, field.GetFieldID())
	if err != nil {
		return err
	}
	if !isExplicitClusteringKey && !hasImmutableSnapshot {
		return nil
	}

	if isAutoIndex && !userAutoIndexMetricSpecified {
		return merr.WrapErrParameterInvalidMsg(
			"metric_type must be explicitly specified when creating AUTOINDEX on vector clustering key field %s",
			field.GetName(),
		)
	}

	reqMetricRaw, mErr := funcutil.GetAttrByKeyFromRepeatedKV(common.MetricTypeKey, indexParams)
	if mErr != nil || strings.TrimSpace(reqMetricRaw) == "" {
		return merr.WrapErrParameterInvalidMsg(
			"metric_type is required when creating vector index on clustering key field %s",
			field.GetName(),
		)
	}
	normReqMetric, nErr := clusterutil.NormalizeMetricType(reqMetricRaw)
	if nErr != nil {
		return merr.WrapErrParameterInvalidErr(
			nErr,
			"unsupported metric_type %s on vector clustering key field %s",
			reqMetricRaw, field.GetName(),
		)
	}

	if !hasImmutableSnapshot {
		return nil
	}
	if expectedMetric == "" {
		return merr.WrapErrServiceUnavailable(
			fmt.Sprintf("cannot verify immutable cluster stats snapshot metric_type on field %s while cluster initialization is in flight", field.GetName()),
		)
	}
	if normReqMetric != expectedMetric {
		return merr.WrapErrParameterInvalidMsg(
			"cannot change metric_type of vector clustering key field %s from %s to %s because its cluster stats snapshot cannot be replaced",
			field.GetName(), expectedMetric, normReqMetric,
		)
	}
	return nil
}

// ValidateEnableClusteringKey verifies that enabling is_clustering_key=true on fieldID via
// AlterCollectionField does not conflict with an existing immutable ClusterStatsSnapshot on
// another field.
func (s *Server) ValidateEnableClusteringKey(ctx context.Context, collectionID, fieldID int64) error {
	if s == nil || collectionID <= 0 || fieldID <= 0 {
		return nil
	}
	// Scan analyzeMeta BEFORE DataViewManager.Latest to pair lock-free with
	// reconcileOneInitTask (which publishes DataView before marking AnalyzeTask.Reconciled).
	if s.analyzeMeta != nil {
		for _, t := range s.analyzeMeta.GetAllTasks() {
			if t == nil || t.GetReconciled() || t.GetCollectionID() != collectionID || !analyze.IsClusterInitAnalyzeTask(t) {
				continue
			}
			if t.GetState() == indexpb.JobState_JobStateFailed {
				continue
			}
			if t.GetFieldID() > 0 && t.GetFieldID() != fieldID {
				return merr.WrapErrParameterInvalidMsg(
					"collection %d already has an active cluster initialization bound to fieldID %d; cannot enable is_clustering_key on fieldID %d",
					collectionID, t.GetFieldID(), fieldID,
				)
			}
		}
	}
	if s.meta != nil && s.meta.DataViewManager != nil {
		lease, err := s.meta.DataViewManager.Latest(ctx, collectionID)
		if err != nil {
			return err
		}
		if lease != nil {
			defer lease.Deref()
			dv := lease.DataView()
			for _, shard := range dv.GetShards() {
				for _, part := range shard.GetPartitions() {
					for _, cs := range part.GetClusterStats() {
						if cs != nil && cs.GetVersion() > 0 {
							existingFID := cs.GetFieldId()
							if existingFID > 0 && existingFID != fieldID {
								return merr.WrapErrParameterInvalidMsg(
									"collection %d already has an immutable cluster stats snapshot bound to fieldID %d; cannot enable is_clustering_key on fieldID %d",
									collectionID, existingFID, fieldID,
								)
							}
						}
					}
				}
			}
		}
	}
	if s.indexMeta != nil && s.meta != nil {
		if coll := s.meta.GetCollection(collectionID); coll != nil && coll.Schema != nil {
			if target := typeutil.GetFieldByID(coll.Schema, fieldID); target != nil && typeutil.IsVectorType(target.GetDataType()) {
				for _, idx := range s.indexMeta.GetIndexesForCollection(collectionID, "") {
					if idx == nil || idx.FieldID != fieldID || idx.IsDeleted {
						continue
					}
					params := append(slices.Clone(idx.TypeParams), idx.IndexParams...)
					if rawMetric, mErr := funcutil.GetAttrByKeyFromRepeatedKV(common.MetricTypeKey, params); mErr != nil || strings.TrimSpace(rawMetric) == "" {
						return merr.WrapErrParameterInvalidMsg(
							"cannot enable is_clustering_key on vector field %s because existing index %s lacks metric_type",
							target.GetName(), idx.IndexName,
						)
					}
				}
			}
		}
	}
	return nil
}

func (s *Server) resolveLockedClusteringVectorMetric(ctx context.Context, collectionID, fieldID int64) (bool, string, error) {
	extractRefMetric := func(ref *clusteringpb.ClusterSnapshotRef) (bool, string, error) {
		if ref == nil || ref.GetVersion() <= 0 || ref.GetPath() == "" || s.meta == nil {
			return false, "", nil
		}
		snap, err := s.meta.LoadClusterStatsSnapshot(ctx, ref.GetPath(), ref)
		if err != nil {
			return true, "", err
		}
		if snap == nil || snap.Metadata() == nil {
			return true, "", merr.WrapErrDataIntegrityMsg("cluster stats snapshot metadata missing at %s", ref.GetPath())
		}
		rawMetric := snap.Metadata().GetVector().GetMetricType()
		if rawMetric == "" {
			return true, "", merr.WrapErrDataIntegrityMsg("cluster stats snapshot missing vector metric_type at %s", ref.GetPath())
		}
		norm, normErr := clusterutil.NormalizeMetricType(rawMetric)
		if normErr != nil {
			return true, "", normErr
		}
		return true, norm, nil
	}

	if s.meta != nil && s.meta.DataViewManager != nil {
		lease, err := s.meta.DataViewManager.Latest(ctx, collectionID)
		if err != nil {
			return false, "", err
		}
		if lease != nil {
			defer lease.Deref()
			dv := lease.DataView()
			root := s.meta.CompactionStorageRoot()
			for _, shard := range dv.GetShards() {
				for _, part := range shard.GetPartitions() {
					for _, cs := range part.GetClusterStats() {
						if cs != nil && cs.GetVersion() > 0 && cs.GetFieldId() == fieldID {
							ref := dataview.PartitionStatsToSnapshotRef(root, collectionID, part.GetPartitionId(), shard.GetVchannel(), cs)
							return extractRefMetric(ref)
						}
					}
				}
			}
		}
	}
	return false, "", nil
}

func (s *Server) AlterIndex(ctx context.Context, req *indexpb.AlterIndexRequest) (*commonpb.Status, error) {
	mlog.Info(context.TODO(), "received AlterIndex request",
		mlog.Any("params", req.GetParams()),
		mlog.Any("deletekeys", req.GetDeleteKeys()))

	if req.IndexName == "" {
		return merr.Status(merr.WrapErrParameterInvalidMsg("index name is empty")), nil
	}

	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		mlog.Warn(ctx, msgDataCoordIsUnhealthy(paramtable.GetNodeID()), mlog.Err(err))
		return merr.Status(err), nil
	}

	broadcaster, err := s.ddl.StartBroadcastWithCollectionID(ctx, req.GetCollectionID())
	if err != nil {
		return merr.Status(err), nil
	}
	defer broadcaster.Close()

	indexes := s.indexMeta.GetIndexesForCollection(req.GetCollectionID(), req.GetIndexName())
	if len(indexes) == 0 {
		err := merr.WrapErrIndexNotFound(req.GetIndexName())
		return merr.Status(err), nil
	}
	for _, idx := range indexes {
		if index.IsPKIndex(idx) {
			return merr.Status(merr.WrapErrParameterInvalidMsg("altering %s index %s is not supported", common.KVIndexType, idx.IndexName)), nil
		}
	}

	if len(req.GetDeleteKeys()) > 0 && len(req.GetParams()) > 0 {
		return merr.Status(merr.WrapErrParameterInvalidMsg("cannot provide both DeleteKeys and ExtraParams")), nil
	}

	if s.mixCoord != nil && !indexparams.OnlyHotReloadableIndexParams(req.GetParams(), req.GetDeleteKeys()) {
		loaded, err := isCollectionLoaded(ctx, s.mixCoord, req.GetCollectionID())
		if err != nil {
			mlog.Warn(ctx, "fail to check if collection is loaded", mlog.String("indexName", req.GetIndexName()), mlog.FieldCollectionID(req.GetCollectionID()), mlog.Err(err))
			return merr.Status(err), nil
		}
		if loaded {
			return merr.Status(merr.WrapErrCollectionLoaded(fmt.Sprintf("%d", req.GetCollectionID()), "can't alter index on loaded collection, please release the collection first")), nil
		}
	}

	collInfo, err := s.handler.GetCollection(ctx, req.GetCollectionID())
	if err != nil {
		mlog.Warn(context.TODO(), "failed to get collection", mlog.Err(err))
		return merr.Status(err), nil
	}
	schemaHelper, err := typeutil.CreateSchemaHelper(collInfo.Schema)
	if err != nil {
		mlog.Warn(context.TODO(), "failed to create schema helper", mlog.Err(err))
		return merr.Status(err), nil
	}

	reqIndexParamMap := funcutil.KeyValuePair2Map(req.GetParams())

	// The indexes are shared with IndexMeta; edit shallow copies. The param
	// lists below are replaced by new lists, never written in place.
	for i, idx := range indexes {
		c := *idx
		idx = &c
		indexes[i] = idx
		fieldSchema, err := schemaHelper.GetFieldFromID(idx.FieldID)
		if err != nil {
			mlog.Warn(ctx, "failed to get field schema", mlog.Err(err))
			return merr.Status(err), nil
		}
		isVecIndex := typeutil.IsVectorType(fieldSchema.DataType)
		if len(req.GetParams()) > 0 {
			err = common.ValidateAutoIndexMmapConfig(Params.AutoIndexConfig.Enable.GetAsBool(), isVecIndex, reqIndexParamMap)
			if err != nil {
				mlog.Warn(context.TODO(), "failed to validate auto index mmap config", mlog.Err(err))
				return merr.Status(err), nil
			}

			// update user index params
			newUserIndexParams := index.UpdateParams(idx.UserIndexParams, req.GetParams())
			mlog.Info(context.TODO(), "alter index user index params",
				mlog.String("indexName", idx.IndexName),
				mlog.Any("params", newUserIndexParams),
			)
			idx.UserIndexParams = newUserIndexParams

			// update index params
			newIndexParams := index.UpdateParams(idx.IndexParams, req.GetParams())
			mlog.Info(context.TODO(), "alter index index params",
				mlog.String("indexName", idx.IndexName),
				mlog.Any("params", newIndexParams),
			)
			idx.IndexParams = newIndexParams
			sortParamsByKey(idx.UserIndexParams, idx.IndexParams)
		} else if len(req.GetDeleteKeys()) > 0 {
			// delete user index params
			newUserIndexParams := index.DeleteParams(idx.UserIndexParams, req.GetDeleteKeys())
			mlog.Info(context.TODO(), "alter index user deletekeys",
				mlog.String("indexName", idx.IndexName),
				mlog.Any("params", newUserIndexParams),
			)
			idx.UserIndexParams = newUserIndexParams

			// delete index params
			newIndexParams := index.DeleteParams(idx.IndexParams, req.GetDeleteKeys())
			mlog.Info(context.TODO(), "alter index index deletekeys",
				mlog.String("indexName", idx.IndexName),
				mlog.Any("params", newIndexParams),
			)
			idx.IndexParams = newIndexParams
			sortParamsByKey(idx.UserIndexParams, idx.IndexParams)
		}

		if err := indexparamcheck.ValidateIndexParams(idx, isVecIndex); err != nil {
			return merr.Status(err), nil
		}
	}

	indexIDs := lo.Map(indexes, func(idx *model.Index, _ int) int64 {
		return idx.IndexID
	})
	msg := message.NewAlterIndexMessageBuilderV2().
		WithHeader(&message.AlterIndexMessageHeader{
			CollectionId: req.GetCollectionID(),
			IndexIds:     indexIDs,
		}).
		WithBody(&message.AlterIndexMessageBody{
			FieldIndexes: lo.Map(indexes, func(idx *model.Index, _ int) *indexpb.FieldIndex {
				return model.MarshalIndexModel(idx)
			}),
		}).
		WithControlChannelBroadcast().
		MustBuildBroadcast()
	if _, err := broadcaster.Broadcast(ctx, msg); err != nil {
		mlog.Warn(context.TODO(), "failed to broadcast alter index message", mlog.Err(err))
		return merr.Status(err), nil
	}

	mlog.Info(context.TODO(), "broadcast alter index message successfully", mlog.Int64("collectionID", req.GetCollectionID()), mlog.Int64s("indexIDs", indexIDs))
	return merr.Success(), nil
}

// GetIndexState gets the index state of the index name in the request from Proxy.
// Deprecated
func (s *Server) GetIndexState(ctx context.Context, req *indexpb.GetIndexStateRequest) (*indexpb.GetIndexStateResponse, error) {
	mlog.Info(context.TODO(), "receive GetIndexState request")

	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		mlog.Warn(ctx, msgDataCoordIsUnhealthy(paramtable.GetNodeID()), mlog.Err(err))
		return &indexpb.GetIndexStateResponse{
			Status: merr.Status(err),
		}, nil
	}

	indexes := s.indexMeta.GetIndexesForCollection(req.GetCollectionID(), req.GetIndexName())
	if len(indexes) == 0 {
		err := merr.WrapErrIndexNotFound(req.GetIndexName())
		mlog.Warn(context.TODO(), "GetIndexState fail", mlog.Err(err))
		return &indexpb.GetIndexStateResponse{
			Status: merr.Status(err),
		}, nil
	}
	if len(indexes) > 1 {
		mlog.Warn(ctx, msgAmbiguousIndexName())
		err := merr.WrapErrIndexDuplicate(req.GetIndexName())
		return &indexpb.GetIndexStateResponse{
			Status: merr.Status(err),
		}, nil
	}
	ret := &indexpb.GetIndexStateResponse{
		Status: merr.Success(),
		State:  commonpb.IndexState_Finished,
	}

	indexInfo := &indexpb.IndexInfo{}
	// The total rows of all indexes should be based on the current perspective
	segments := s.selectSegmentIndexesStats(ctx, req.GetCollectionID(), meta.SegmentFilterFunc(func(info *meta.SegmentInfo) bool {
		return info.GetLevel() != datapb.SegmentLevel_L0 && (meta.IsFlush(info) || info.GetState() == commonpb.SegmentState_Dropped)
	}))

	s.completeIndexInfo(indexInfo, indexes[0], segments, false, indexes[0].CreateTime)
	ret.State = indexInfo.State
	ret.FailReason = indexInfo.IndexStateFailReason

	mlog.Info(context.TODO(), "GetIndexState success",
		mlog.String("state", ret.GetState().String()),
	)
	return ret, nil
}

func (s *Server) GetSegmentIndexState(ctx context.Context, req *indexpb.GetSegmentIndexStateRequest) (*indexpb.GetSegmentIndexStateResponse, error) {
	mlog.Info(context.TODO(), "receive GetSegmentIndexState",
		mlog.String("IndexName", req.GetIndexName()),
		mlog.Int64s("segmentIDs", req.GetSegmentIDs()),
	)

	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		mlog.Warn(ctx, msgDataCoordIsUnhealthy(paramtable.GetNodeID()), mlog.Err(err))
		return &indexpb.GetSegmentIndexStateResponse{
			Status: merr.Status(err),
		}, nil
	}

	ret := &indexpb.GetSegmentIndexStateResponse{
		Status: merr.Success(),
		States: make([]*indexpb.SegmentIndexState, 0),
	}
	indexID2CreateTs := s.indexMeta.GetIndexIDByName(req.GetCollectionID(), req.GetIndexName())
	if len(indexID2CreateTs) == 0 {
		err := merr.WrapErrIndexNotFound(req.GetIndexName())
		mlog.Warn(context.TODO(), "GetSegmentIndexState fail", mlog.String("indexName", req.GetIndexName()), mlog.Err(err))
		return &indexpb.GetSegmentIndexStateResponse{
			Status: merr.Status(err),
		}, nil
	}
	for _, segID := range req.GetSegmentIDs() {
		for indexID := range indexID2CreateTs {
			state := s.indexMeta.GetSegmentIndexState(req.GetCollectionID(), segID, indexID)
			ret.States = append(ret.States, state)
		}
	}
	mlog.Info(context.TODO(), "GetSegmentIndexState successfully", mlog.String("indexName", req.GetIndexName()))
	return ret, nil
}

func (s *Server) selectSegmentIndexesStats(ctx context.Context, collectionID int64, filters ...meta.SegmentFilter) map[int64]*indexStats {
	ret := make(map[int64]*indexStats)

	segments, groups := s.meta.SelectSegmentsWithUnpublishedGroups(ctx, collectionID, filters...)
	segmentIDs := lo.Map(segments, func(info *meta.SegmentInfo, i int) int64 {
		return info.GetID()
	})
	if len(segments) == 0 {
		return ret
	}
	// A replacement group owns the index-build frontier even before it owns
	// query visibility. Count its current outputs once, rather than waiting on
	// parents that deliberately stop receiving new index tasks.
	hasCompactionLineage := false
	segmentsIndexes := s.indexMeta.GetSegmentsIndexStates(segments[0].CollectionID, segmentIDs)
	if s.droppedSinceSnapshot(ctx, segments, segmentsIndexes) {
		// Re-read the group frontier together with its replacement segments.
		segments, groups = s.meta.SelectSegmentsWithUnpublishedGroups(ctx, collectionID, filters...)
	}
	outputs, replaced := typeutil.NewUniqueSet(), typeutil.NewUniqueSet()
	for _, g := range groups {
		if g.State == model.SegmentChangeStateAborted || g.State == model.SegmentChangeStateFailed {
			// Private members may still be Flushed until reclamation drops them.
			replaced.Insert(g.UnpublishedSegmentIDs()...)
			continue
		}
		if len(g.SupersededSegmentIDs) == 0 {
			continue
		}
		outputs.Insert(g.NewSegmentIDs...)
		replaced.Insert(g.SupersededSegmentIDs...)
		for _, job := range g.SortJobs {
			if !outputs.Contain(job.InputSegmentID) {
				replaced.Insert(job.InputSegmentID)
			}
		}
	}
	for _, info := range segments {
		if replaced.Contain(info.GetID()) {
			continue
		}
		hasCompactionLineage = hasCompactionLineage || len(info.GetCompactionFrom()) > 0
		is := &indexStats{
			ID:                  info.GetID(),
			numRows:             info.GetNumOfRows(),
			compactionFrom:      info.GetCompactionFrom(),
			indexStates:         segmentsIndexes[info.GetID()],
			state:               info.GetState(),
			earliestTs:          info.GetEarliestTs(),
			isImporting:         info.GetIsImporting(),
			isInvisible:         info.GetIsInvisible(),
			createdByCompaction: info.GetCreatedByCompaction(),
			segmentInfo:         info,
			isGroupOutput:       outputs.Contain(info.GetID()),
		}
		ret[info.GetID()] = is
	}
	if hasCompactionLineage {
		for segmentID := range s.queryServingSegments(ctx, ret) {
			ret[segmentID].isQueryable = true
		}
	}
	return ret
}

// queryServingSegments projects the same channel frontier as query recovery,
// without seek positions or loaded-collection state. It is computed once per
// metadata snapshot, rather than once per requested index.
func (s *Server) queryServingSegments(ctx context.Context, segments map[int64]*indexStats) typeutil.UniqueSet {
	serving := make(typeutil.UniqueSet)
	if s.handler == nil {
		return serving
	}
	type channelKey struct {
		collectionID int64
		channel      string
	}
	channels := make(map[channelKey]struct{})
	for _, segment := range segments {
		info := segment.segmentInfo
		if info == nil {
			continue
		}
		key := channelKey{collectionID: info.GetCollectionID(), channel: info.GetInsertChannel()}
		channels[key] = struct{}{}
	}
	for key := range channels {
		// Query recovery also admits growing and L0 metadata. Keep its full
		// ancestry input, even though those segments have no index statistics.
		infos := lo.Filter(s.meta.GetRealSegmentsForChannel(key.channel), func(info *meta.SegmentInfo, _ int) bool {
			return info.GetCollectionID() == key.collectionID
		})
		validInfos := make(map[int64]*meta.SegmentInfo)
		flushedIDs, droppedIDs := make(typeutil.UniqueSet), make(typeutil.UniqueSet)
		for _, info := range infos {
			recoverable, err := isQueryRecoverableSegment(info)
			if err != nil || !recoverable {
				continue
			}
			if segment := segments[info.GetID()]; segment != nil {
				segment.isRecoverable = true
				if info.GetStorageVersion() == storage.StorageV3 {
					// An ancestor must reference committed data before it
					// can establish index coverage, even if query admission
					// permits its growing placeholder with positions/binlogs.
					committed, err := meta.HasCommittedManifest(info)
					segment.isRecoverable = err == nil && committed
				}
			}
			validInfos[info.GetID()] = info
			if info.GetIsInvisible() && info.GetCreatedByCompaction() {
				continue
			}
			switch {
			case info.GetState() == commonpb.SegmentState_Dropped:
				droppedIDs.Insert(info.GetID())
			case meta.IsFlushState(info.GetState()) && !info.GetIsInvisible() && info.GetLevel() != datapb.SegmentLevel_L0:
				flushedIDs.Insert(info.GetID())
			}
		}
		indexedInfos := index.FilterInIndexedSegments(ctx, s.handler, s.indexMeta, false, infos...)
		indexed := typeutil.NewUniqueSet(lo.Map(indexedInfos, func(info *meta.SegmentInfo, _ int) int64 { return info.GetID() })...)
		frontier, _ := retrieveQuerySegments(validInfos, flushedIDs, droppedIDs, indexed)
		hasKnownCycle := newQueryLineageCycleChecker(validInfos)
		for segmentID := range frontier {
			if segment := segments[segmentID]; segment != nil && segment.isRecoverable && !hasKnownCycle(segmentID) {
				serving.Insert(segmentID)
			}
		}
	}
	return serving
}

// newQueryLineageCycleChecker detects known cycles in the full query-recovery
// graph, including paths through growing and L0 metadata. A retained ancestor
// can serve its own data after older parents have been GCed, so missing history
// is not a cycle. Nodes leading to a known cycle cannot establish coverage.
func newQueryLineageCycleChecker(validSegmentInfos map[int64]*meta.SegmentInfo) func(int64) bool {
	const (
		visiting = iota + 1
		cyclic
		acyclic
	)
	results := make(map[int64]int)
	var check func(int64) bool
	check = func(segmentID int64) bool {
		switch results[segmentID] {
		case visiting, cyclic:
			return true
		case acyclic:
			return false
		}
		segment := validSegmentInfos[segmentID]
		if segment == nil {
			return false
		}
		results[segmentID] = visiting
		for _, parentID := range segment.GetCompactionFrom() {
			if check(parentID) {
				results[segmentID] = cyclic
				return true
			}
		}
		results[segmentID] = acyclic
		return false
	}
	return check
}

// droppedSinceSnapshot reports whether a segment that the snapshot sees as
// flushed has a failed index state and is no longer flushed in meta.
func (s *Server) droppedSinceSnapshot(ctx context.Context, segments []*meta.SegmentInfo, segmentsIndexes map[int64]map[int64]*indexpb.SegmentIndexState) bool {
	for _, info := range segments {
		if !meta.IsFlushState(info.GetState()) || !hasFailedSegmentIndex(segmentsIndexes[info.GetID()]) {
			continue
		}
		if current := s.meta.GetSegment(ctx, info.GetID()); current == nil || !meta.IsFlushState(current.GetState()) {
			return true
		}
	}
	return false
}

func hasFailedSegmentIndex(states map[int64]*indexpb.SegmentIndexState) bool {
	for _, state := range states {
		if state.GetState() == commonpb.IndexState_Failed {
			return true
		}
	}
	return false
}

func (s *Server) countIndexedRows(indexInfo *indexpb.IndexInfo, segments map[int64]*indexStats) int64 {
	unIndexed, indexed := typeutil.NewSet[int64](), typeutil.NewSet[int64]()
	for segID, seg := range segments {
		if seg.state != commonpb.SegmentState_Flushed && seg.state != commonpb.SegmentState_Flushing {
			continue
		}
		segIdx, ok := seg.indexStates[indexInfo.IndexID]
		if !ok {
			unIndexed.Insert(segID)
			continue
		}
		switch segIdx.GetState() {
		case commonpb.IndexState_Finished:
			indexed.Insert(segID)
		default:
			unIndexed.Insert(segID)
		}
	}
	retrieveContinue := len(unIndexed) != 0
	visited := typeutil.NewSet[int64]()
	for retrieveContinue {
		for segID := range unIndexed {
			unIndexed.Remove(segID)
			if visited.Contain(segID) {
				continue
			}
			visited.Insert(segID)
			segment := segments[segID]
			if segment == nil || len(segment.compactionFrom) == 0 {
				continue
			}
			for _, fromID := range segment.compactionFrom {
				fromSeg := segments[fromID]
				if fromSeg == nil {
					continue
				}
				if segIndex, ok := fromSeg.indexStates[indexInfo.IndexID]; ok && segIndex.GetState() == commonpb.IndexState_Finished {
					indexed.Insert(fromID)
					continue
				}
				unIndexed.Insert(fromID)
			}
		}
		retrieveContinue = len(unIndexed) != 0
	}
	indexedRows := int64(0)
	for segID := range indexed {
		segment := segments[segID]
		if segment != nil {
			indexedRows += segment.numRows
		}
	}
	return indexedRows
}

// newIndexCoverageChecker recognizes complete ancestor coverage for one index
// using only recoverable segments in the selected query frontier. The caller
// trusts the requested segment's own finished index independently of this view.
func newIndexCoverageChecker(indexID int64, segments map[int64]*indexStats) func(int64) bool {
	const (
		visiting = iota + 1
		covered
		uncovered
	)
	results := make(map[int64]int)
	var check func(int64) bool
	check = func(segmentID int64) bool {
		switch results[segmentID] {
		case covered:
			return true
		case visiting, uncovered:
			return false
		}
		segment := segments[segmentID]
		if segment == nil || !segment.isRecoverable || (segment.isInvisible && segment.createdByCompaction) || segment.isImporting ||
			(segment.state != commonpb.SegmentState_Flushed &&
				segment.state != commonpb.SegmentState_Flushing &&
				segment.state != commonpb.SegmentState_Dropped) {
			results[segmentID] = uncovered
			return false
		}
		if state, ok := segment.indexStates[indexID]; ok && state.GetState() == commonpb.IndexState_Finished && segment.isQueryable {
			results[segmentID] = covered
			return true
		}
		results[segmentID] = visiting
		if len(segment.compactionFrom) > 0 {
			allCovered := true
			for _, parentID := range segment.compactionFrom {
				parent := segments[parentID]
				if parent == nil || parent.segmentInfo == nil || segment.segmentInfo == nil ||
					parent.segmentInfo.GetCollectionID() != segment.segmentInfo.GetCollectionID() ||
					parent.segmentInfo.GetInsertChannel() != segment.segmentInfo.GetInsertChannel() ||
					parent.segmentInfo.GetPartitionID() != segment.segmentInfo.GetPartitionID() || !check(parentID) {
					allCovered = false
					break
				}
			}
			if allCovered {
				results[segmentID] = covered
				return true
			}
		}
		results[segmentID] = uncovered
		return false
	}
	return check
}

// completeIndexInfo get the index row count and index task state
// if realTime, calculate current statistics
// Uncommitted imports and invisible compaction outputs do not participate in
// the state. Ordinary flushed segments remain eligible while waiting for sort.
// If not realTime, their data must be at or before ts. Unknown
// timestamps are included conservatively.
// A segment is ready when its own index is finished, or its complete compaction
// ancestry is served by the query frontier with finished indexes for this index.
// Row counts retain their current collection-wide perspective.
func (s *Server) completeIndexInfo(indexInfo *indexpb.IndexInfo, idx *model.Index, segments map[int64]*indexStats, realTime bool, ts Timestamp) {
	if !index.IsSegmentLevelIndex(idx) {
		// No segment builds the index. Its state is persisted with the index,
		// and it covers every row.
		var totalRows int64
		for _, segment := range segments {
			if segment.state == commonpb.SegmentState_Flushed || segment.state == commonpb.SegmentState_Flushing {
				totalRows += segment.numRows
			}
		}
		indexInfo.TotalRows = totalRows
		indexInfo.IndexedRows = totalRows
		indexInfo.PendingIndexRows = 0
		indexInfo.State = idx.State
		indexInfo.IndexStateFailReason = idx.FailReason
		return
	}
	if indexparams.IsJSONFlatIndex(schemapb.DataType_JSON, idx.IndexParams) && s.meta != nil && s.indexMeta != nil && s.indexMeta.JSONFlatIndexFilter(idx.CollectionID)(idx) {
		var totalRows int64
		for _, segment := range segments {
			if segment.state == commonpb.SegmentState_Flushed || segment.state == commonpb.SegmentState_Flushing {
				totalRows += segment.numRows
			}
		}
		indexInfo.TotalRows = totalRows
		indexInfo.IndexedRows = totalRows
		indexInfo.PendingIndexRows = 0
		indexInfo.State = commonpb.IndexState_Finished
		indexInfo.IndexStateFailReason = ""
		return
	}
	var (
		cntNone          = 0
		cntUnissued      = 0
		cntInProgress    = 0
		cntFinished      = 0
		cntFailed        = 0
		failReason       string
		totalRows        = int64(0)
		indexedRows      = int64(0)
		pendingIndexRows = int64(0)
	)

	minIndexVersion := int32(math.MaxInt32)
	maxIndexVersion := int32(math.MinInt32)
	indexCovered := newIndexCoverageChecker(idx.IndexID, segments)

	for segID, seg := range segments {
		if seg.state != commonpb.SegmentState_Flushed && seg.state != commonpb.SegmentState_Flushing {
			continue
		}
		totalRows += seg.numRows
		segIdx, ok := seg.indexStates[idx.IndexID]

		// Import row timestamps do not establish visibility before commit. A
		// zero earliestTs is unknown, rather than evidence of newer data.
		// Only invisible compaction outputs are omitted; ordinary segments
		// still need their requested index while waiting for sort.
		eligible := (seg.isGroupOutput || !seg.isInvisible || !seg.createdByCompaction) && !seg.isImporting && (realTime || seg.earliestTs == 0 || seg.earliestTs <= ts)
		if !ok || segIdx.GetState() != commonpb.IndexState_Finished {
			pendingIndexRows += seg.numRows
		}
		if ok && segIdx.GetState() == commonpb.IndexState_Finished {
			// Real-time row counts and versions describe all current indexes,
			// independently of the visibility filter used for readiness.
			if realTime {
				indexedRows += seg.numRows
			}
			if realTime || eligible {
				if segIdx.IndexVersion < minIndexVersion {
					minIndexVersion = segIdx.IndexVersion
				}
				if segIdx.IndexVersion > maxIndexVersion {
					maxIndexVersion = segIdx.IndexVersion
				}
			}
		}

		if !eligible {
			continue
		}
		if (ok && segIdx.GetState() == commonpb.IndexState_Finished) || indexCovered(segID) {
			cntFinished++
			continue
		}
		if !ok {
			cntUnissued++
			continue
		}

		switch segIdx.GetState() {
		case commonpb.IndexState_IndexStateNone:
			// can't to here
			mlog.Warn(context.TODO(), "receive unexpected index state: IndexStateNone", mlog.Int64("segmentID", segID))
			cntNone++
		case commonpb.IndexState_Unissued:
			cntUnissued++
		case commonpb.IndexState_InProgress:
			cntInProgress++
		case commonpb.IndexState_Failed:
			cntFailed++
			failReason += fmt.Sprintf("%d: %s;", segID, segIdx.FailReason)
		}
	}

	if realTime {
		indexInfo.IndexedRows = indexedRows
	} else {
		indexInfo.IndexedRows = s.countIndexedRows(indexInfo, segments)
	}
	indexInfo.TotalRows = totalRows
	indexInfo.PendingIndexRows = pendingIndexRows
	indexInfo.MinIndexVersion = minIndexVersion
	indexInfo.MaxIndexVersion = maxIndexVersion
	switch {
	case cntFailed > 0:
		indexInfo.State = commonpb.IndexState_Failed
		indexInfo.IndexStateFailReason = failReason
	case cntInProgress > 0 || cntUnissued > 0:
		indexInfo.State = commonpb.IndexState_InProgress
	case cntNone > 0:
		indexInfo.State = commonpb.IndexState_IndexStateNone
	default:
		indexInfo.State = commonpb.IndexState_Finished
	}

	mlog.RatedInfo(context.TODO(), rate.Limit(60), "completeIndexInfo success", mlog.Int64("collectionID", idx.CollectionID), mlog.Int64("indexID", idx.IndexID),
		mlog.Int64("totalRows", indexInfo.TotalRows), mlog.Int64("indexRows", indexInfo.IndexedRows),
		mlog.Int64("pendingIndexRows", indexInfo.PendingIndexRows),
		mlog.String("state", indexInfo.State.String()), mlog.String("failReason", indexInfo.IndexStateFailReason),
		mlog.Int32("minIndexVersion", indexInfo.MinIndexVersion), mlog.Int32("maxIndexVersion", indexInfo.MaxIndexVersion))
}

// GetIndexBuildProgress get the index building progress by num rows.
// Deprecated
func (s *Server) GetIndexBuildProgress(ctx context.Context, req *indexpb.GetIndexBuildProgressRequest) (*indexpb.GetIndexBuildProgressResponse, error) {
	mlog.Info(context.TODO(), "receive GetIndexBuildProgress request", mlog.String("indexName", req.GetIndexName()))

	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		mlog.Warn(ctx, msgDataCoordIsUnhealthy(paramtable.GetNodeID()), mlog.Err(err))
		return &indexpb.GetIndexBuildProgressResponse{
			Status: merr.Status(err),
		}, nil
	}

	indexes := s.indexMeta.GetIndexesForCollection(req.GetCollectionID(), req.GetIndexName())
	if len(indexes) == 0 {
		err := merr.WrapErrIndexNotFound(req.GetIndexName())
		mlog.Warn(context.TODO(), "GetIndexBuildProgress fail", mlog.String("indexName", req.IndexName), mlog.Err(err))
		return &indexpb.GetIndexBuildProgressResponse{
			Status: merr.Status(err),
		}, nil
	}

	if len(indexes) > 1 {
		mlog.Warn(ctx, msgAmbiguousIndexName())
		err := merr.WrapErrIndexDuplicate(req.GetIndexName())
		return &indexpb.GetIndexBuildProgressResponse{
			Status: merr.Status(err),
		}, nil
	}
	indexInfo := &indexpb.IndexInfo{
		CollectionID:     req.GetCollectionID(),
		IndexID:          indexes[0].IndexID,
		IndexedRows:      0,
		TotalRows:        0,
		PendingIndexRows: 0,
		State:            0,
	}

	// The total rows of all indexes should be based on the current perspective
	segments := s.selectSegmentIndexesStats(ctx, req.GetCollectionID(), meta.SegmentFilterFunc(func(info *meta.SegmentInfo) bool {
		return info.GetLevel() != datapb.SegmentLevel_L0 && (meta.IsFlush(info) || info.GetState() == commonpb.SegmentState_Dropped)
	}))

	s.completeIndexInfo(indexInfo, indexes[0], segments, false, indexes[0].CreateTime)
	mlog.Info(context.TODO(), "GetIndexBuildProgress success", mlog.Int64("collectionID", req.GetCollectionID()),
		mlog.String("indexName", req.GetIndexName()))
	return &indexpb.GetIndexBuildProgressResponse{
		Status:           merr.Success(),
		IndexedRows:      indexInfo.IndexedRows,
		TotalRows:        indexInfo.TotalRows,
		PendingIndexRows: indexInfo.PendingIndexRows,
	}, nil
}

// indexStats just for indexing statistics.
// Please use it judiciously.
type indexStats struct {
	ID                  int64
	numRows             int64
	compactionFrom      []int64
	indexStates         map[int64]*indexpb.SegmentIndexState
	state               commonpb.SegmentState
	earliestTs          uint64
	isImporting         bool
	isInvisible         bool
	createdByCompaction bool
	segmentInfo         *meta.SegmentInfo
	isRecoverable       bool
	isQueryable         bool
	isGroupOutput       bool
}

// DescribeIndex describe the index info of the collection.
func (s *Server) DescribeIndex(ctx context.Context, req *indexpb.DescribeIndexRequest) (*indexpb.DescribeIndexResponse, error) {
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		mlog.Warn(ctx, msgDataCoordIsUnhealthy(paramtable.GetNodeID()), mlog.Err(err))
		return &indexpb.DescribeIndexResponse{
			Status: merr.Status(err),
		}, nil
	}

	indexes := s.indexMeta.GetIndexesForCollection(req.GetCollectionID(), req.GetIndexName())
	if len(indexes) == 0 {
		err := merr.WrapErrIndexNotFound(req.GetIndexName())
		mlog.RatedWarn(context.TODO(), rate.Limit(60), "DescribeIndex fail", mlog.Err(err))
		return &indexpb.DescribeIndexResponse{
			Status: merr.Status(err),
		}, nil
	}

	// The total rows of all indexes should be based on the current perspective
	segments := s.selectSegmentIndexesStats(ctx, req.GetCollectionID(), meta.SegmentFilterFunc(func(info *meta.SegmentInfo) bool {
		return info.GetLevel() != datapb.SegmentLevel_L0 && (meta.IsFlush(info) || info.GetState() == commonpb.SegmentState_Dropped)
	}))

	indexInfos := make([]*indexpb.IndexInfo, 0)
	for _, idx := range indexes {
		indexInfo := &indexpb.IndexInfo{
			CollectionID:         idx.CollectionID,
			FieldID:              idx.FieldID,
			IndexName:            idx.IndexName,
			IndexID:              idx.IndexID,
			TypeParams:           idx.TypeParams,
			IndexParams:          idx.IndexParams,
			IndexedRows:          0,
			TotalRows:            0,
			State:                0,
			IndexStateFailReason: "",
			IsAutoIndex:          idx.IsAutoIndex,
			UserIndexParams:      idx.UserIndexParams,
		}
		createTs := idx.CreateTime
		if req.GetTimestamp() != 0 {
			createTs = req.GetTimestamp()
		}
		s.completeIndexInfo(indexInfo, idx, segments, false, createTs)
		indexInfos = append(indexInfos, indexInfo)
	}
	// Sort deterministically by (fieldID, indexID) since the index map iterates in random order.
	sort.Slice(indexInfos, func(i, j int) bool {
		if indexInfos[i].GetFieldID() != indexInfos[j].GetFieldID() {
			return indexInfos[i].GetFieldID() < indexInfos[j].GetFieldID()
		}
		return indexInfos[i].GetIndexID() < indexInfos[j].GetIndexID()
	})
	return &indexpb.DescribeIndexResponse{
		Status:     merr.Success(),
		IndexInfos: indexInfos,
	}, nil
}

// GetIndexStatistics get the statistics of the index. DescribeIndex doesn't contain statistics.
func (s *Server) GetIndexStatistics(ctx context.Context, req *indexpb.GetIndexStatisticsRequest) (*indexpb.GetIndexStatisticsResponse, error) {
	mlog.Info(context.TODO(), "receive GetIndexStatistics request", mlog.String("indexName", req.GetIndexName()))
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		mlog.Warn(ctx, msgDataCoordIsUnhealthy(paramtable.GetNodeID()), mlog.Err(err))
		return &indexpb.GetIndexStatisticsResponse{
			Status: merr.Status(err),
		}, nil
	}

	indexes := s.indexMeta.GetIndexesForCollection(req.GetCollectionID(), req.GetIndexName())
	if len(indexes) == 0 {
		err := merr.WrapErrIndexNotFound(req.GetIndexName())
		mlog.Warn(context.TODO(), "GetIndexStatistics fail",
			mlog.String("indexName", req.GetIndexName()),
			mlog.Err(err))
		return &indexpb.GetIndexStatisticsResponse{
			Status: merr.Status(err),
		}, nil
	}

	// The total rows of all indexes should be based on the current perspective
	segments := s.selectSegmentIndexesStats(ctx, req.GetCollectionID(), meta.SegmentFilterFunc(func(info *meta.SegmentInfo) bool {
		return info.GetLevel() != datapb.SegmentLevel_L0 && (meta.IsFlush(info) || info.GetState() == commonpb.SegmentState_Dropped)
	}))

	indexInfos := make([]*indexpb.IndexInfo, 0)
	for _, idx := range indexes {
		indexInfo := &indexpb.IndexInfo{
			CollectionID:         idx.CollectionID,
			FieldID:              idx.FieldID,
			IndexName:            idx.IndexName,
			IndexID:              idx.IndexID,
			TypeParams:           idx.TypeParams,
			IndexParams:          idx.IndexParams,
			IndexedRows:          0,
			TotalRows:            0,
			State:                0,
			IndexStateFailReason: "",
			IsAutoIndex:          idx.IsAutoIndex,
			UserIndexParams:      idx.UserIndexParams,
		}
		s.completeIndexInfo(indexInfo, idx, segments, true, idx.CreateTime)
		indexInfos = append(indexInfos, indexInfo)
	}
	mlog.Debug(context.TODO(), "GetIndexStatisticsResponse success",
		mlog.String("indexName", req.GetIndexName()))
	return &indexpb.GetIndexStatisticsResponse{
		Status:     merr.Success(),
		IndexInfos: indexInfos,
	}, nil
}

func isCollectionLoaded(ctx context.Context, mc types.MixCoord, collID int64) (bool, error) {
	// get all loading collections
	resp, err := mc.ShowLoadCollections(ctx, &querypb.ShowCollectionsRequest{
		CollectionIDs: []int64{collID},
	})
	if respErr := merr.CheckRPCCall(resp, err); respErr != nil {
		if errors.Is(respErr, merr.ErrCollectionNotLoaded) {
			return false, nil
		}
		return false, respErr
	}

	for _, loadedCollID := range resp.GetCollectionIDs() {
		if collID == loadedCollID {
			return true, nil
		}
	}
	return false, nil
}

// DropIndex deletes indexes based on IndexName. One IndexName corresponds to the index of an entire column. A column is
// divided into many segments, and each segment corresponds to an IndexBuildID. DataCoord uses IndexBuildID to record
// index tasks.
func (s *Server) DropIndex(ctx context.Context, req *indexpb.DropIndexRequest) (*commonpb.Status, error) {
	mlog.Info(context.TODO(), "receive DropIndex request",
		mlog.Int64s("partitionIDs", req.GetPartitionIDs()), mlog.String("indexName", req.GetIndexName()),
		mlog.Bool("drop all indexes", req.GetDropAll()))

	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		mlog.Warn(ctx, msgDataCoordIsUnhealthy(paramtable.GetNodeID()), mlog.Err(err))
		return merr.Status(err), nil
	}

	// Compatibility logic. To prevent the index on the corresponding segments
	// from being dropped at the same time when dropping_partition in version 2.1
	if len(req.PartitionIDs) > 0 {
		mlog.Warn(context.TODO(), "drop index on partition is deprecated, please use drop index on collection instead",
			mlog.Int64s("partitionIDs", req.GetPartitionIDs()))
		return merr.Success(), nil
	}

	// Create a new broadcaster for the collection.
	broadcaster, err := s.ddl.StartBroadcastWithCollectionID(ctx, req.GetCollectionID())
	if err != nil {
		return merr.Status(err), nil
	}
	defer broadcaster.Close()

	indexes := s.indexMeta.GetIndexesForCollection(req.GetCollectionID(), req.GetIndexName())
	if len(indexes) == 0 {
		mlog.Info(ctx, fmt.Sprintf("there is no index on collection: %d with the index name: %s", req.CollectionID, req.IndexName))
		return merr.Success(), nil
	}
	if !req.GetDropAll() && len(indexes) > 1 {
		mlog.Warn(ctx, msgAmbiguousIndexName())
		err := merr.WrapErrIndexDuplicate(req.GetIndexName())
		return merr.Status(err), nil
	}
	// we do not support drop vector index on loaded collection
	loaded, err := isCollectionLoaded(ctx, s.mixCoord, req.GetCollectionID())
	if err != nil {
		mlog.Warn(context.TODO(), "fail to check if collection is loaded", mlog.String("indexName", req.IndexName), mlog.Int64("collectionID", req.GetCollectionID()), mlog.Err(err))
		return merr.Status(err), nil
	}
	if loaded {
		schema, err := s.getSchema(ctx, req.GetCollectionID())
		if err != nil {
			return merr.Status(err), nil
		}
		// check if there is any vector index to drop
		for _, idx := range indexes {
			field := typeutil.GetField(schema, idx.FieldID)
			if field == nil {
				// Field already dropped from schema (cascade drop from DropCollectionField),
				// skip validation and proceed with index cleanup
				mlog.Info(ctx, "field already dropped from schema, proceeding with index drop",
					mlog.String("indexName", req.IndexName),
					mlog.FieldCollectionID(req.GetCollectionID()),
					mlog.FieldFieldID(idx.FieldID))
				continue
			}
			if typeutil.IsVectorType(field.GetDataType()) {
				mlog.Warn(context.TODO(), "vector index cannot be dropped on loaded collection", mlog.String("indexName", req.IndexName), mlog.Int64("collectionID", req.GetCollectionID()), mlog.Int64("fieldID", idx.FieldID))
				return merr.Status(merr.WrapErrParameterInvalidMsg("vector index cannot be dropped on loaded collection: %d", req.GetCollectionID())), nil
			}
		}
	}
	indexIDs := make([]UniqueID, 0, len(indexes))
	hasPKIndex := false
	for _, idx := range indexes {
		indexIDs = append(indexIDs, idx.IndexID)
		hasPKIndex = hasPKIndex || index.IsPKIndex(idx)
	}

	msg, err := s.buildDropIndexMessage(ctx, req.GetCollectionID(), indexIDs, hasPKIndex)
	if err != nil {
		mlog.Warn(ctx, "failed to build drop index message", mlog.Err(err))
		return merr.Status(err), nil
	}

	if _, err := broadcaster.Broadcast(ctx, msg); err != nil {
		mlog.Warn(context.TODO(), "failed to broadcast drop index message", mlog.Err(err))
		return merr.Status(err), nil
	}
	mlog.Info(context.TODO(), "DropIndex success", mlog.Int64s("partitionIDs", req.GetPartitionIDs()),
		mlog.String("indexName", req.GetIndexName()), mlog.Int64s("indexIDs", indexIDs))
	return merr.Success(), nil
}

// GetIndexInfos gets the index file paths for segment from DataCoord.
func (s *Server) GetIndexInfos(ctx context.Context, req *indexpb.GetIndexInfoRequest) (*indexpb.GetIndexInfoResponse, error) {
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		mlog.Warn(ctx, msgDataCoordIsUnhealthy(paramtable.GetNodeID()), mlog.Err(err))
		return &indexpb.GetIndexInfoResponse{
			Status: merr.Status(err),
		}, nil
	}
	ret := &indexpb.GetIndexInfoResponse{
		Status:      merr.Success(),
		SegmentInfo: map[int64]*indexpb.SegmentInfo{},
	}

	segmentIDs := lo.Uniq(req.GetSegmentIDs())
	indexes, segmentsIndexes, segments := s.captureLoadIndexSnapshot(ctx, req.GetCollectionID(), segmentIDs)
	definitions := lo.SliceToMap(packQueryViewCollectionIndexInfos(indexes), func(index *indexpb.IndexInfo) (int64, *indexpb.IndexInfo) {
		return index.GetIndexID(), index
	})
	pinned := make([]*datapb.SegmentInfo, len(segmentIDs))
	resolved := make([]map[int64]*model.SegmentIndex, len(segmentIDs))
	group, readCtx := errgroup.WithContext(ctx)
	group.SetLimit(meta.SegmentIndexManifestReadConcurrency())
	for i, segID := range segmentIDs {
		group.Go(func() error {
			if err := readCtx.Err(); err != nil {
				return err
			}
			segment := segments[segID]
			if segment == nil || segment.GetCollectionID() != req.GetCollectionID() {
				return nil
			}
			pinned[i] = segment.SegmentInfo
			var err error
			resolved[i], err = s.meta.ResolveSegmentIndexes(readCtx, pinned[i], segmentsIndexes[segID], definitions)
			return err
		})
	}
	if err := group.Wait(); err != nil {
		return &indexpb.GetIndexInfoResponse{Status: merr.Status(err)}, nil
	}
	for i, segID := range segmentIDs {
		segIdxes := resolved[i]
		ret.SegmentInfo[segID] = &indexpb.SegmentInfo{
			CollectionID: req.GetCollectionID(),
			SegmentID:    segID,
			EnableIndex:  false,
			IndexInfos:   make([]*indexpb.IndexFilePathInfo, 0),
		}
		if len(segIdxes) != 0 {
			ret.SegmentInfo[segID].EnableIndex = true
			for _, segIdx := range segIdxes {
				if segIdx.IndexState == commonpb.IndexState_Finished {
					indexFilePaths, err := meta.SegmentIndexFilePaths(s.meta.ChunkManager.RootPath(), segIdx, pinned[i])
					if err != nil {
						return &indexpb.GetIndexInfoResponse{Status: merr.Status(err)}, nil
					}
					definition := definitions[segIdx.IndexID]
					indexParams := segmentIndexParams(definition.GetIndexParams(), definition.GetTypeParams(), segIdx.IndexType)
					info := indexFilePathInfo(segID, segIdx, definition, indexParams)
					info.IndexFilePaths = indexFilePaths
					ret.SegmentInfo[segID].IndexInfos = append(ret.SegmentInfo[segID].IndexInfos, info)
				}
			}
		}
	}

	return ret, nil
}

// projectIndexResourceInfo includes only the metadata needed by resource preflight.
func projectIndexResourceInfo(collectionID int64, segments []*datapb.SegmentInfo, indexes []*model.Index, tasks map[int64]map[int64]*model.SegmentIndex) (map[int64]*indexpb.SegmentInfo, error) {
	definitions := lo.SliceToMap(packQueryViewCollectionIndexInfos(indexes), func(index *indexpb.IndexInfo) (int64, *indexpb.IndexInfo) {
		return index.GetIndexID(), index
	})
	result := make(map[int64]*indexpb.SegmentInfo, len(segments))
	for _, segment := range segments {
		if segment.GetCollectionID() != collectionID {
			continue
		}
		id := segment.GetID()
		records, _, err := meta.MergeSegmentIndexSummaries(segment, tasks[id], func(indexID int64) bool {
			return definitions[indexID] != nil
		})
		if err != nil {
			return nil, err
		}
		resourceInfo := &indexpb.SegmentInfo{CollectionID: collectionID, SegmentID: id}
		for _, record := range records {
			definition := definitions[record.IndexID]
			if definition == nil || record.IndexState != commonpb.IndexState_Finished {
				continue
			}
			params := common.CloneKeyValuePairs(definition.GetIndexParams())
			params = append(params, common.CloneKeyValuePairs(definition.GetTypeParams())...)
			info := indexFilePathInfo(id, record, definition, params)
			hasArtifact := record.HasArtifact()
			info.HasArtifact = &hasArtifact
			resourceInfo.IndexInfos = append(resourceInfo.IndexInfos, info)
		}
		result[id] = resourceInfo
	}
	return result, nil
}

func indexFilePathInfo(segmentID int64, record *model.SegmentIndex, definition *indexpb.IndexInfo, params []*commonpb.KeyValuePair) *indexpb.IndexFilePathInfo {
	// Derive the reserved load marker from the artifact, including for legacy loaders.
	params = slices.DeleteFunc(params, func(p *commonpb.KeyValuePair) bool { return p.GetKey() == common.PKIndexTypeKey })
	if indexparams.IsPKLookupArtifact(record.IndexID, definition.GetFieldID(), record.IndexType) {
		params = append(params, &commonpb.KeyValuePair{Key: common.PKIndexTypeKey, Value: common.PKIndexTypeSTLSort})
	}
	// params may hold pairs shared with IndexMeta; replace, never write.
	for i, param := range params {
		if param.GetKey() == common.IndexTypeKey && record.IndexType != "" && record.IndexType != param.GetValue() {
			params[i] = &commonpb.KeyValuePair{Key: param.GetKey(), Value: record.IndexType}
			break
		}
	}
	if record.LegacyRowDomain {
		params = append(params[:len(params):len(params)], &commonpb.KeyValuePair{
			Key: common.LegacyRowDomainKey, Value: "true",
		})
	}
	name := definition.GetIndexName()
	if record.IndexType != "" {
		name = record.IndexType
	}
	return &indexpb.IndexFilePathInfo{
		SegmentID:                 segmentID,
		FieldID:                   definition.GetFieldID(),
		IndexID:                   record.IndexID,
		BuildID:                   record.BuildID,
		IndexName:                 name,
		IndexType:                 record.IndexType,
		IndexParams:               params,
		SerializedSize:            record.IndexSerializedSize,
		MemSize:                   record.IndexMemSize,
		IndexVersion:              record.IndexVersion,
		NumRows:                   record.NumRows,
		CurrentIndexVersion:       record.CurrentIndexVersion,
		CurrentScalarIndexVersion: record.CurrentScalarIndexVersion,
		EncryptionState:           record.EncryptionState,
		IndexStorePathVersion:     record.IndexStorePathVersion,
	}
}

// ListIndexes returns all indexes created on provided collection.
func (s *Server) ListIndexes(ctx context.Context, req *indexpb.ListIndexesRequest) (*indexpb.ListIndexesResponse, error) {
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		mlog.Warn(ctx, msgDataCoordIsUnhealthy(paramtable.GetNodeID()), mlog.Err(err))
		return &indexpb.ListIndexesResponse{
			Status: merr.Status(err),
		}, nil
	}

	indexes := s.indexMeta.GetPhysicalIndexesForCollection(req.GetCollectionID())

	indexInfos := lo.Map(indexes, func(idx *model.Index, _ int) *indexpb.IndexInfo {
		return &indexpb.IndexInfo{
			CollectionID:    idx.CollectionID,
			FieldID:         idx.FieldID,
			IndexName:       idx.IndexName,
			IndexID:         idx.IndexID,
			TypeParams:      idx.TypeParams,
			IndexParams:     idx.IndexParams,
			IsAutoIndex:     idx.IsAutoIndex,
			UserIndexParams: idx.UserIndexParams,
		}
	})
	return &indexpb.ListIndexesResponse{
		Status:     merr.Success(),
		IndexInfos: indexInfos,
	}, nil
}
