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
	"cmp"
	"context"
	sio "io"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"time"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/clusteringindex"
	"github.com/milvus-io/milvus/internal/util/clusterparquet"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const (
	scalarInitReservoirSampleCap = 65536
)

type chunkManagerBlobWriter struct {
	cm storage.ChunkManager
}

func (w chunkManagerBlobWriter) Write(ctx context.Context, key string, data []byte) error {
	return w.cm.Write(ctx, key, data)
}

type plannedCentroidEntry struct {
	origIdx  int
	groupIdx int32
}

func resolveMaxActiveGroupCap(rawMax int32) int {
	if rawMax <= 0 || int(rawMax) > clusterutil.MaxActiveClusterGroups {
		return clusterutil.MaxActiveClusterGroups
	}
	return int(rawMax)
}

// Init and Refresh use the same head index settings for a given snapshot.
func clusterHeadIndexParams(numCentroids int, metricType string) map[string]string {
	params := paramtable.Get().DataCoordCfg.GetClusterIndexParams()
	if numCentroids == 1 {
		params["index_type"] = "FLAT"
	}
	params["metric_type"] = metricType
	return params
}

// buildInitialVectorClusterSnapshot converts single-CGO trained K-Means FP32 centroids + C++ BuildCompactionPlan
// groupOffsets into an immutable V=1 ClusterStatsSnapshot (with single-RowGroup 8-column centroids.parquet,
// self-contained head/*, optional pure-NULL is_null_group ONLY when fieldNullable == true, and <= maxActiveGroups
// active groups) under candidate.Path (<analyze_version>/<version>-<attemptUUID>/).
// When 0 valid non-null (and for COSINE, non-zero-norm) vectors exist in the input sample, returns (nil, "", nil)
// so DataCoord defers V=1 snapshot publication until valid geometric vectors arrive.
func buildInitialVectorClusterSnapshot(
	ctx context.Context,
	cm storage.ChunkManager,
	req *workerpb.AnalyzeRequest,
	centroidsFP32 []float32,
	groupOffsets []int32,
	trainedDim int64,
) (*clusteringpb.ClusterSnapshotRef, string, error) {
	if cm == nil {
		return nil, "", merr.WrapErrServiceInternalMsg("missing object store for initial vector cluster snapshot")
	}
	candidate := req.GetCandidateSnapshot()
	if candidate == nil {
		return nil, "", nil
	}
	if len(req.GetPluginContext()) > 0 || (req.GetSchema() != nil && hookutil.ContainsCipherProperties(req.GetSchema().GetProperties(), nil)) {
		return nil, "", merr.Wrap(merr.ErrServiceUnimplemented, "cluster index does not support CMEK-encrypted collections yet")
	}
	scope := candidate.GetScope()
	if candidate.GetVersion() != 1 || scope == nil ||
		(req.GetCollectionID() > 0 && scope.GetCollectionId() != req.GetCollectionID()) ||
		(req.GetPartitionID() > 0 && scope.GetPartitionId() != req.GetPartitionID()) ||
		(req.GetFieldID() > 0 && scope.GetFieldId() != req.GetFieldID()) {
		return nil, "", merr.WrapErrDataIntegrityMsg("candidate snapshot scope/version mismatch on vector Analyze task %d", req.GetTaskID())
	}
	root := req.GetStorageConfig().GetRootPath()
	parsedScope, analyzeVer, parsedVer, attemptID, ok := metautil.ParseClusterStatsSnapshotPathAttempt(root, candidate.GetPath())
	if !ok || attemptID == "" || analyzeVer <= 0 || parsedVer != candidate.GetVersion() || !proto.Equal(parsedScope, scope) {
		return nil, "", merr.WrapErrDataIntegrityMsg("invalid V=1 vector candidate snapshot path %q (requires 7-level <analyze_version> and non-empty attemptID)", candidate.GetPath())
	}
	artifactPrefix, ok := metautil.ClusterSnapshotDirFromPath(candidate.GetPath())
	if !ok {
		return nil, "", merr.WrapErrDataIntegrityMsg("invalid V=1 vector candidate snapshot dir %q", candidate.GetPath())
	}
	groupBegin := req.GetClusterGroupIdBegin()
	if groupBegin <= 0 {
		return nil, "", merr.WrapErrDataIntegrityMsg("missing pre-allocated cluster_group_id_begin for Analyze task %d", req.GetTaskID())
	}

	if len(centroidsFP32) == 0 || len(groupOffsets) == 0 {
		mlog.Info(ctx, "Analyze found 0 valid non-null/non-zero vectors; deferring V=1 snapshot publication",
			mlog.FieldTaskID(req.GetTaskID()),
			mlog.FieldCollectionID(scope.GetCollectionId()),
			mlog.FieldPartitionID(scope.GetPartitionId()))
		return nil, "", nil
	}

	dim := req.GetDim()
	if trainedDim > 0 && dim != trainedDim {
		return nil, "", merr.WrapErrDataIntegrityMsg("trained centroid dim %d != request dim %d on Analyze task %d", trainedDim, dim, req.GetTaskID())
	}
	if dim <= 0 || int64(len(centroidsFP32)) != int64(len(groupOffsets))*dim {
		return nil, "", merr.WrapErrDataIntegrityMsg("trained centroid buffer len %d != %d*%d", len(centroidsFP32), len(groupOffsets), dim)
	}
	metricType, err := clusterutil.NormalizeMetricType(req.GetMetricType())
	if err != nil {
		return nil, "", err
	}

	// Pure-NULL is_null_group exists IFF field.Nullable == true (COSINE zero-norm vectors stay in normal groups).
	fieldNullable := req.GetFieldNullable() || req.GetField().GetNullable()
	maxActiveGroups := resolveMaxActiveGroupCap(req.GetMaxActiveGroups())
	if fieldNullable && maxActiveGroups < 2 {
		return nil, "", merr.WrapErrDataIntegrityMsg("max_active_groups=%d too small for nullable Vector scope requiring pure-NULL special group", maxActiveGroups)
	}
	normalCap := maxActiveGroups
	if fieldNullable {
		normalCap = maxActiveGroups - 1
	}

	entries := make([]plannedCentroidEntry, 0, len(groupOffsets))
	distinctGroups := make(map[int32]struct{})
	for i, g := range groupOffsets {
		if g < 0 || int(g) >= normalCap {
			return nil, "", merr.WrapErrDataIntegrityMsg("C++ BuildCompactionPlan returned out-of-range group offset %d (normalCap=%d)", g, normalCap)
		}
		entries = append(entries, plannedCentroidEntry{origIdx: i, groupIdx: g})
		distinctGroups[g] = struct{}{}
	}

	dimInt := int(dim)
	nextGID := groupBegin
	groupStates := make([]*clusteringpb.GroupState, 0, len(distinctGroups)+1)
	if fieldNullable {
		groupStates = append(groupStates, &clusteringpb.GroupState{
			GroupId:        nextGID,
			DisableVersion: 0,
			IsNullGroup:    true,
		})
		nextGID++
	}

	slices.SortFunc(entries, func(a, b plannedCentroidEntry) int {
		if c := cmp.Compare(a.groupIdx, b.groupIdx); c != 0 {
			return c
		}
		return cmp.Compare(a.origIdx, b.origIdx)
	})

	centroidRows := make([]clusterutil.CentroidRow, 0, len(entries))
	compactGroup := make(map[int32]int64, len(distinctGroups))
	groupNextLocal := make(map[int64]int32, len(distinctGroups))
	groupCentroidCount := make(map[int64]int32, len(distinctGroups))
	groupOrder := make([]int64, 0, len(distinctGroups))
	for _, e := range entries {
		gid, exists := compactGroup[e.groupIdx]
		if !exists {
			gid = nextGID
			nextGID++
			compactGroup[e.groupIdx] = gid
			groupNextLocal[gid] = 1
			groupOrder = append(groupOrder, gid)
		}
		localID := groupNextLocal[gid]
		if localID == math.MaxInt32 {
			return nil, "", merr.WrapErrDataIntegrityMsg("group-local cluster_local_id overflow on group %d", gid)
		}
		groupNextLocal[gid] = localID + 1
		groupCentroidCount[gid]++
		cVec, cErr := extractNormalizedInitialCentroid(centroidsFP32[e.origIdx*dimInt:(e.origIdx+1)*dimInt], metricType, e.origIdx)
		if cErr != nil {
			return nil, "", cErr
		}
		centroidRows = append(centroidRows, clusterutil.CentroidRow{
			GroupID:        gid,
			ClusterLocalID: localID,
			Centroid:       cVec,
		})
	}
	for _, gid := range groupOrder {
		groupStates = append(groupStates, &clusteringpb.GroupState{
			GroupId:        gid,
			TotalCentroids: groupCentroidCount[gid],
		})
	}

	slices.SortFunc(groupStates, func(a, b *clusteringpb.GroupState) int {
		return cmp.Compare(a.GetGroupId(), b.GetGroupId())
	})
	slices.SortFunc(centroidRows, func(a, b clusterutil.CentroidRow) int {
		if c := cmp.Compare(a.GroupID, b.GroupID); c != 0 {
			return c
		}
		return cmp.Compare(a.ClusterLocalID, b.ClusterLocalID)
	})

	centroidsParquetBytes, err := clusterparquet.MarshalCentroidsParquet(
		centroidRows, candidate.GetVersion(), metricType, dim,
	)
	if err != nil {
		return nil, "", err
	}
	centroidsOut := artifactPrefix + metautil.ClusterCentroidsFile
	if err := cm.Write(ctx, centroidsOut, centroidsParquetBytes); err != nil {
		return nil, "", err
	}

	flatCentroids := make([]float32, len(centroidRows)*dimInt)
	for i, r := range centroidRows {
		copy(flatCentroids[i*dimInt:(i+1)*dimInt], r.Centroid)
	}

	headParams := clusterHeadIndexParams(len(centroidRows), metricType)

	md := &clusteringpb.ClusterStatsSnapshot{
		FormatVersion:  clusterutil.SnapshotFormatVersion,
		Scope:          proto.Clone(scope).(*clusteringpb.ClusterScope),
		Version:        candidate.GetVersion(),
		AnalyzeVersion: analyzeVer,
		DataType:       req.GetFieldType(),
		Groups:         groupStates,
		AnalyzeTime:    req.GetAnalyzeTime(),
		Spec: &clusteringpb.ClusterStatsSnapshot_Vector{
			Vector: &clusteringpb.VectorClusterSpec{
				MetricType:        metricType,
				Dim:               dim,
				NumCentroids:      int32(len(centroidRows)),
				CentroidsFile:     centroidsOut,
				CentroidsFileSize: int64(len(centroidsParquetBytes)),
				HeadIndexParams:   headParams,
				HeadIndexVersion:  clusteringindex.DefaultHeadVersion(),
			},
		},
	}

	headFiles, err := clusteringindex.Build(ctx, chunkManagerBlobWriter{cm: cm}, md, flatCentroids, artifactPrefix)
	if err != nil {
		return nil, "", err
	}
	md.GetVector().HeadIndexFiles = headFiles
	if err := writeInitialScalarSample(ctx, cm, req, md, artifactPrefix); err != nil {
		return nil, "", merr.Wrap(err, "sample scalar rows for initial vector cluster snapshot")
	}

	if err := clusterutil.ValidatePublicationArtifacts(md, nil, candidate, root); err != nil {
		return nil, "", err
	}
	snap, err := clusterutil.NewSnapshot(md)
	if err != nil {
		return nil, "", err
	}
	snapBytes, err := snap.MarshalBinary()
	if err != nil {
		return nil, "", err
	}
	if err := cm.Write(ctx, candidate.GetPath(), snapBytes); err != nil {
		return nil, "", err
	}

	mlog.Info(ctx, "Analyze built initial V=1 vector ClusterStatsSnapshot",
		mlog.FieldTaskID(req.GetTaskID()),
		mlog.Int64("analyzeVersion", analyzeVer),
		mlog.Int64("version", candidate.GetVersion()),
		mlog.Int("centroids", len(centroidRows)),
		mlog.Int("groups", len(groupStates)),
		mlog.Bool("hasSpecialGroup", fieldNullable),
		mlog.Int32("scalarSampleRows", md.GetVector().GetScalarSampleRows()),
		mlog.String("path", candidate.GetPath()))
	return proto.Clone(candidate).(*clusteringpb.ClusterSnapshotRef), centroidsOut, nil
}

func extractNormalizedInitialCentroid(src []float32, metricType string, fallbackSeed int) ([]float32, error) {
	if len(src) == 0 {
		return nil, merr.WrapErrDataIntegrityMsg("empty initial centroid vector")
	}
	for _, v := range src {
		if math.IsNaN(float64(v)) || math.IsInf(float64(v), 0) {
			return nil, merr.WrapErrDataIntegrityMsg("non-finite coordinate in initial centroid")
		}
	}
	if metricType == "COSINE" {
		if normed, ok := normalizeUnitFP32(src); ok {
			return normed, nil
		}
		// Substitute a deterministic canonical unit basis vector when opposing nonzero samples cancel to 0.
		out := make([]float32, len(src))
		idx := fallbackSeed
		if idx < 0 {
			idx = -idx
		}
		axis := idx % len(src)
		if (idx/len(src))%2 == 1 {
			out[axis] = -1.0
		} else {
			out[axis] = 1.0
		}
		return out, nil
	}
	out := make([]float32, len(src))
	copy(out, src)
	return out, nil
}

func executeScalarClusterInit(
	ctx context.Context,
	cm storage.ChunkManager,
	req *workerpb.AnalyzeRequest,
) (*clusteringpb.ClusterSnapshotRef, error) {
	if cm == nil {
		return nil, merr.WrapErrServiceInternalMsg("missing object store for scalar cluster init")
	}
	candidate := req.GetCandidateSnapshot()
	if candidate == nil {
		return nil, merr.WrapErrDataIntegrityMsg("missing candidate snapshot on scalar Analyze task %d", req.GetTaskID())
	}
	if len(req.GetPluginContext()) > 0 || (req.GetSchema() != nil && hookutil.ContainsCipherProperties(req.GetSchema().GetProperties(), nil)) {
		return nil, merr.Wrap(merr.ErrServiceUnimplemented, "cluster index does not support CMEK-encrypted collections yet")
	}
	scope := candidate.GetScope()
	if candidate.GetVersion() != 1 || scope == nil ||
		(req.GetCollectionID() > 0 && scope.GetCollectionId() != req.GetCollectionID()) ||
		(req.GetPartitionID() > 0 && scope.GetPartitionId() != req.GetPartitionID()) ||
		(req.GetFieldID() > 0 && scope.GetFieldId() != req.GetFieldID()) {
		return nil, merr.WrapErrDataIntegrityMsg("candidate snapshot scope/version mismatch on scalar Analyze task %d", req.GetTaskID())
	}
	root := req.GetStorageConfig().GetRootPath()
	parsedScope, analyzeVer, parsedVer, attemptID, ok := metautil.ParseClusterStatsSnapshotPathAttempt(root, candidate.GetPath())
	if !ok || attemptID == "" || analyzeVer <= 0 || parsedVer != candidate.GetVersion() || !proto.Equal(parsedScope, scope) {
		return nil, merr.WrapErrDataIntegrityMsg("invalid V=1 scalar candidate snapshot path %q (requires 7-level <analyze_version> and non-empty attemptID)", candidate.GetPath())
	}
	groupBegin := req.GetClusterGroupIdBegin()
	if groupBegin <= 0 {
		return nil, merr.WrapErrDataIntegrityMsg("missing pre-allocated cluster_group_id_begin for scalar Analyze task %d", req.GetTaskID())
	}
	schema := req.GetSchema()
	if schema == nil {
		return nil, merr.WrapErrDataIntegrityMsg("missing schema on scalar Analyze task %d", req.GetTaskID())
	}
	ckField := typeutil.GetField(schema, scope.GetFieldId())
	if ckField == nil || !clusterutil.IsScalarClusterDataType(ckField.GetDataType()) {
		return nil, merr.WrapErrDataIntegrityMsg("invalid scalar clustering key field %d", scope.GetFieldId())
	}

	seenSegIDs := make(map[int64]struct{}, len(req.GetSegments()))
	segments := make([]*datapb.CompactionSegmentBinlogs, 0, len(req.GetSegments()))
	for _, s := range req.GetSegments() {
		if s == nil {
			continue
		}
		if _, dup := seenSegIDs[s.GetSegmentID()]; dup {
			return nil, merr.WrapErrDataIntegrityMsg("duplicate segment %d in scalar Analyze task %d", s.GetSegmentID(), req.GetTaskID())
		}
		if (s.GetCollectionID() > 0 && s.GetCollectionID() != scope.GetCollectionId()) ||
			(s.GetPartitionID() > 0 && s.GetPartitionID() != scope.GetPartitionId()) {
			return nil, merr.WrapErrDataIntegrityMsg("foreign segment %d in scalar Analyze task %d", s.GetSegmentID(), req.GetTaskID())
		}
		seenSegIDs[s.GetSegmentID()] = struct{}{}
		cloned := proto.Clone(s).(*datapb.CompactionSegmentBinlogs)
		if cloned.GetManifest() != "" {
			cloned.FieldBinlogs = nil
			cloned.Deltalogs = nil
		}
		segments = append(segments, cloned)
	}
	if err := binlog.DecompressCompactionBinlogsWithRootPath(root, segments); err != nil {
		return nil, err
	}

	slices.SortFunc(segments, func(a, b *datapb.CompactionSegmentBinlogs) int {
		return cmp.Compare(a.GetSegmentID(), b.GetSegmentID())
	})

	ttlDuration := time.Duration(req.GetCollectionTtlSeconds()) * time.Second
	if ttlDuration <= 0 {
		if ttl, err := common.GetCollectionTTL(schema.GetProperties()); err == nil && ttl > 0 {
			ttlDuration = ttl
		}
	}
	ttlField := resolveTTLField(schema)
	now := time.Now()

	reservoir := newScalarStreamingReservoir(scalarInitReservoirSampleCap, uint64(req.GetTaskID()))
	var totalRows int64
	for _, seg := range segments {
		localRows, err := sampleScalarColumnIntoReservoir(
			ctx, cm, req.GetStorageConfig(), seg, schema, ckField, ttlField, ttlDuration, now, reservoir,
		)
		if err != nil {
			return nil, err
		}
		totalRows += localRows
	}
	samples := reservoir.samples

	if totalRows == 0 {
		mlog.Info(ctx, "Scalar Analyze found 0 rows; deferring snapshot publication",
			mlog.FieldTaskID(req.GetTaskID()),
			mlog.FieldCollectionID(scope.GetCollectionId()),
			mlog.FieldPartitionID(scope.GetPartitionId()))
		return nil, nil
	}

	fieldNullable := req.GetFieldNullable() || ckField.GetNullable()
	maxActiveGroups := resolveMaxActiveGroupCap(req.GetMaxActiveGroups())
	if fieldNullable && maxActiveGroups < 2 {
		return nil, merr.WrapErrDataIntegrityMsg("max_active_groups=%d too small for nullable Scalar scope requiring pure-NULL special group", maxActiveGroups)
	}
	normalCap := maxActiveGroups
	if fieldNullable {
		normalCap = maxActiveGroups - 1
	}
	preferRows := max(int64(1), req.GetPreferSegmentRows())
	targetGroups := int(math.Ceil(float64(totalRows) / float64(preferRows)))
	targetGroups = max(1, min(targetGroups, normalCap))

	groupStates, ranges, err := clusterutil.BuildInitialScalarGroupsFromSamples(
		ckField.GetDataType(),
		samples,
		targetGroups,
		groupBegin,
		fieldNullable,
	)
	if err != nil {
		return nil, err
	}

	md := &clusteringpb.ClusterStatsSnapshot{
		FormatVersion:  clusterutil.SnapshotFormatVersion,
		Scope:          proto.Clone(scope).(*clusteringpb.ClusterScope),
		Version:        candidate.GetVersion(),
		AnalyzeVersion: analyzeVer,
		DataType:       ckField.GetDataType(),
		Groups:         groupStates,
		AnalyzeTime:    req.GetAnalyzeTime(),
		Spec: &clusteringpb.ClusterStatsSnapshot_Scalar{
			Scalar: &clusteringpb.ScalarClusterSpec{
				Ranges: ranges,
			},
		},
	}
	if err := clusterutil.ValidatePublicationArtifacts(md, nil, candidate, root); err != nil {
		return nil, err
	}
	snap, err := clusterutil.NewSnapshot(md)
	if err != nil {
		return nil, err
	}
	snapBytes, err := snap.MarshalBinary()
	if err != nil {
		return nil, err
	}
	if err := cm.Write(ctx, candidate.GetPath(), snapBytes); err != nil {
		return nil, err
	}

	mlog.Info(ctx, "Analyze built initial V=1 scalar ClusterStatsSnapshot",
		mlog.FieldTaskID(req.GetTaskID()),
		mlog.Int64("analyzeVersion", analyzeVer),
		mlog.Int64("version", candidate.GetVersion()),
		mlog.Int("groups", len(ranges)),
		mlog.Int64("totalRows", totalRows),
		mlog.String("path", candidate.GetPath()))
	return proto.Clone(candidate).(*clusteringpb.ClusterSnapshotRef), nil
}

type scalarStreamingReservoir struct {
	capSamples  int
	rng         *rand.Rand
	samples     []any
	nonNullSeen int64
}

func newScalarStreamingReservoir(capSamples int, seed uint64) *scalarStreamingReservoir {
	capSamples = max(1, capSamples)
	return &scalarStreamingReservoir{
		capSamples: capSamples,
		rng:        rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15)),
		samples:    make([]any, 0, min(capSamples, 4096)),
	}
}

func (r *scalarStreamingReservoir) observe(val any) {
	r.nonNullSeen++
	if len(r.samples) < r.capSamples {
		r.samples = append(r.samples, val)
	} else if j := r.rng.Int64N(r.nonNullSeen); j < int64(r.capSamples) {
		r.samples[j] = val
	}
}

func sampleScalarColumnIntoReservoir(
	ctx context.Context,
	cm storage.ChunkManager,
	storageCfg *indexpb.StorageConfig,
	seg *datapb.CompactionSegmentBinlogs,
	schema *schemapb.CollectionSchema,
	ckField *schemapb.FieldSchema,
	ttlField *schemapb.FieldSchema,
	ttlDuration time.Duration,
	now time.Time,
	reservoir *scalarStreamingReservoir,
) (int64, error) {
	hasDelta := seg.GetManifest() != ""
	if !hasDelta {
		for _, dl := range seg.GetDeltalogs() {
			if len(dl.GetBinlogs()) > 0 {
				hasDelta = true
				break
			}
		}
	}

	var (
		pkField      *schemapb.FieldSchema
		entityFilter compaction.EntityFilter
		needFilter   bool
	)
	if hasDelta || ttlDuration > 0 || ttlField != nil {
		var pkErr error
		pkField, pkErr = typeutil.GetPrimaryFieldSchema(schema)
		if pkErr != nil {
			return 0, pkErr
		}
		var delta map[any]typeutil.Timestamp
		if hasDelta {
			deltaOpts := []storage.RwOption{
				storage.WithDownloader(cm.MultiRead),
				storage.WithStorageConfig(storageCfg),
			}
			var dErr error
			delta, dErr = compaction.ComposeDeleteFromDeltalogs(ctx, pkField.GetDataType(), seg, deltaOpts...)
			if dErr != nil {
				return 0, dErr
			}
		}
		needFilter = len(delta) > 0 || ttlDuration > 0 || ttlField != nil
		if needFilter {
			entityFilter = compaction.NewEntityFilter(delta, ttlDuration.Nanoseconds(), now, seg.GetCommitTimestamp())
		}
	}

	neededFields := typeutil.NewSet[int64](ckField.GetFieldID())
	var readSchema *schemapb.CollectionSchema
	if needFilter {
		neededFields.Insert(pkField.GetFieldID(), common.TimeStampField)
		if ttlField != nil {
			neededFields.Insert(ttlField.GetFieldID())
		}
		readSchema = buildProjectedReadSchema(schema, neededFields)
		if typeutil.GetField(readSchema, common.TimeStampField) == nil {
			readSchema.Fields = append(readSchema.Fields, &schemapb.FieldSchema{
				FieldID:  common.TimeStampField,
				Name:     common.TimeStampFieldName,
				DataType: schemapb.DataType_Int64,
			})
		}
	} else {
		readSchema = proto.Clone(schema).(*schemapb.CollectionSchema)
		readSchema.Fields = []*schemapb.FieldSchema{ckField}
		readSchema.StructArrayFields = nil
	}

	opts := []storage.RwOption{
		storage.WithDownloader(cm.MultiRead),
		storage.WithCollectionID(seg.GetCollectionID()),
		storage.WithVersion(seg.GetStorageVersion()),
		storage.WithStorageConfig(storageCfg),
		storage.WithNeededFields(neededFields),
	}

	var (
		reader storage.RecordReader
		err    error
	)
	if seg.GetManifest() != "" {
		reader, err = storage.NewManifestRecordReader(ctx, seg.GetManifest(), readSchema, opts...)
	} else {
		fieldBinlogs := seg.GetFieldBinlogs()
		if seg.GetStorageVersion() == storage.StorageV1 {
			v1 := make([]*datapb.FieldBinlog, 0, neededFields.Len())
			for _, fb := range fieldBinlogs {
				if neededFields.Contain(fb.GetFieldID()) {
					v1 = append(v1, fb)
				}
			}
			fieldBinlogs = v1
		}
		reader, err = storage.NewBinlogRecordReader(ctx, fieldBinlogs, readSchema, opts...)
	}
	if err != nil {
		if err == sio.EOF {
			return 0, nil
		}
		return 0, err
	}
	defer reader.Close()

	var ckDefaultVal any
	hasCKDefault := false
	if ckField.GetDefaultValue() != nil {
		if dv := storage.GetDefaultValue(ckField); dv != nil {
			ckDefaultVal = dv
			hasCKDefault = true
		}
	}

	var totalRows int64
	for {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		r, err := reader.Next()
		if err != nil {
			if err == sio.EOF {
				break
			}
			return 0, err
		}
		if r.Len() == 0 {
			continue
		}
		ckCol, ckExists := storage.TryRecordColumn(r, ckField.GetFieldID())
		var pkCol, tsColRaw, ttlCol arrow.Array
		if needFilter {
			pkCol, _ = storage.TryRecordColumn(r, pkField.GetFieldID())
			tsColRaw, _ = storage.TryRecordColumn(r, common.TimeStampField)
			if ttlField != nil {
				ttlCol, _ = storage.TryRecordColumn(r, ttlField.GetFieldID())
			}
		}
		for i := 0; i < r.Len(); i++ {
			if needFilter {
				filtered, fErr := filteredRow(pkField, pkCol, tsColRaw, ttlCol, entityFilter, i)
				if fErr != nil {
					return 0, fErr
				}
				if filtered {
					continue
				}
			}
			totalRows++
			var (
				val any
				ok  bool
			)
			if !ckExists || ckCol == nil {
				if !hasCKDefault {
					continue
				}
				val, ok = ckDefaultVal, true
			} else if ckCol.IsNull(i) {
				continue
			} else {
				val, ok = extractArrowScalarValue(ckField.GetDataType(), ckCol, i)
			}
			if !ok {
				continue
			}
			reservoir.observe(val)
		}
	}
	return totalRows, nil
}

func extractArrowScalarValue(dtype schemapb.DataType, col any, idx int) (any, bool) {
	switch dtype {
	case schemapb.DataType_Bool:
		c, ok := col.(*array.Boolean)
		if !ok {
			return nil, false
		}
		return c.Value(idx), true
	case schemapb.DataType_Int8:
		c, ok := col.(*array.Int8)
		if !ok {
			return nil, false
		}
		return c.Value(idx), true
	case schemapb.DataType_Int16:
		c, ok := col.(*array.Int16)
		if !ok {
			return nil, false
		}
		return c.Value(idx), true
	case schemapb.DataType_Int32:
		c, ok := col.(*array.Int32)
		if !ok {
			return nil, false
		}
		return c.Value(idx), true
	case schemapb.DataType_Int64, schemapb.DataType_Timestamptz:
		c, ok := col.(*array.Int64)
		if !ok {
			return nil, false
		}
		return c.Value(idx), true
	case schemapb.DataType_Float:
		c, ok := col.(*array.Float32)
		if !ok || math.IsNaN(float64(c.Value(idx))) {
			return nil, false
		}
		return c.Value(idx), true
	case schemapb.DataType_Double:
		c, ok := col.(*array.Float64)
		if !ok || math.IsNaN(c.Value(idx)) {
			return nil, false
		}
		return c.Value(idx), true
	case schemapb.DataType_VarChar, schemapb.DataType_String:
		switch c := col.(type) {
		case *array.String:
			return strings.Clone(c.Value(idx)), true
		case *array.LargeString:
			return strings.Clone(c.Value(idx)), true
		default:
			return nil, false
		}
	default:
		return nil, false
	}
}
