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

package compactor

import (
	"context"
	"math"
	"sync"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/flushcommon/io"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/clustering"
	"github.com/milvus-io/milvus/internal/util/clusterparquet"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// extractCompactionDenseVector reads a dense vector row from either *array.FixedSizeBinary (non-nullable)
// or *array.Binary (nullable dense vector in Milvus Go storage).
func extractCompactionDenseVector(col arrow.Array, row int, vecByteWidth int) (raw []byte, isNull bool, err error) {
	if col == nil || col.IsNull(row) {
		return nil, true, nil
	}
	switch arr := col.(type) {
	case *array.FixedSizeBinary:
		v := arr.Value(row)
		if len(v) != vecByteWidth {
			return nil, false, merr.WrapErrDataIntegrityMsg("dense vector row byte width %d != %d", len(v), vecByteWidth)
		}
		return v, false, nil
	case *array.Binary:
		v := arr.Value(row)
		if len(v) != vecByteWidth {
			return nil, false, merr.WrapErrDataIntegrityMsg("nullable dense vector row byte width %d != %d", len(v), vecByteWidth)
		}
		return v, false, nil
	default:
		return nil, false, merr.WrapErrDataIntegrityMsg("unexpected dense vector Arrow column %T", col)
	}
}

func isCompactionClusterKeyNull(r storage.Record, ckField *schemapb.FieldSchema, row int) bool {
	if ckField == nil {
		return false
	}
	col, ok := storage.TryRecordColumn(r, ckField.GetFieldID())
	if !ok || col == nil || col.IsNull(row) {
		return ckField.GetDefaultValue() == nil
	}
	return false
}

func isSlotMaskedCompactor(disableBitset []byte, slot int) bool {
	if len(disableBitset) == 0 || slot < 0 {
		return false
	}
	byteIdx := slot >> 3
	if byteIdx >= len(disableBitset) {
		return false
	}
	return (disableBitset[byteIdx] & (1 << uint(slot&7))) != 0
}

func firstUnmaskedSlotCompactor(disableBitset []byte, numCentroids int) int {
	for slot := 0; slot < numCentroids; slot++ {
		if !isSlotMaskedCompactor(disableBitset, slot) {
			return slot
		}
	}
	return -1
}

func isCompactionPlanCMEKEnabled(plan *datapb.CompactionPlan, collectionID int64) (bool, error) {
	if plan == nil {
		return false, nil
	}
	if len(plan.GetPluginContext()) > 0 {
		return true, nil
	}
	if plan.GetSchema() != nil && hookutil.ContainsCipherProperties(plan.GetSchema().GetProperties(), nil) {
		return true, nil
	}
	pluginCtx, err := hookutil.GetCPluginContext(plan.GetPluginContext(), collectionID)
	if err != nil {
		return false, err
	}
	return pluginCtx != nil, nil
}

func appendEncodedFloat32VectorBytes(dst []byte, dtype schemapb.DataType, vec []float32) []byte {
	switch dtype {
	case schemapb.DataType_FloatVector:
		return append(dst, typeutil.Float32ArrayToBytes(vec)...)
	case schemapb.DataType_Float16Vector:
		return append(dst, typeutil.Float32ArrayToFloat16Bytes(vec)...)
	case schemapb.DataType_BFloat16Vector:
		return append(dst, typeutil.Float32ArrayToBFloat16Bytes(vec)...)
	default:
		return dst
	}
}

func exactLinearScanWritableSlotCompactor(
	vec []float32,
	centroidsFlat []float32,
	dim int,
	metricType string,
	disableBitset []byte,
	numCentroids int,
) int {
	if dim <= 0 || len(vec) != dim || len(centroidsFlat) < numCentroids*dim {
		return -1
	}
	query := vec
	if metricType == "COSINE" {
		var maxAbs float64
		for _, x := range vec {
			fx := float64(x)
			if math.IsNaN(fx) || math.IsInf(fx, 0) {
				return -1
			}
			if ax := math.Abs(fx); ax > maxAbs {
				maxAbs = ax
			}
		}
		if maxAbs == 0 {
			return firstUnmaskedSlotCompactor(disableBitset, numCentroids)
		}
		invMax := 1.0 / maxAbs
		var scaledSq float64
		for _, x := range vec {
			sv := float64(x) * invMax
			scaledSq += sv * sv
		}
		scaledNorm := math.Sqrt(scaledSq)
		if scaledNorm <= 0 || math.IsNaN(scaledNorm) || math.IsInf(scaledNorm, 0) {
			return -1
		}
		scale := invMax / scaledNorm
		normed := make([]float32, dim)
		for i, x := range vec {
			normed[i] = float32(float64(x) * scale)
		}
		query = normed
	}
	bestSlot := -1
	bestDist := math.Inf(1)
	for slot := 0; slot < numCentroids; slot++ {
		if isSlotMaskedCompactor(disableBitset, slot) {
			continue
		}
		cand := centroidsFlat[slot*dim : (slot+1)*dim]
		var d float64
		switch metricType {
		case "IP", "COSINE":
			var dot float64
			for i := 0; i < dim; i++ {
				dot += float64(query[i]) * float64(cand[i])
			}
			d = -dot
		default: // "L2"
			var sq float64
			for i := 0; i < dim; i++ {
				df := float64(query[i]) - float64(cand[i])
				sq += df * df
			}
			d = sq
		}
		if bestSlot < 0 || d < bestDist {
			bestDist = d
			bestSlot = slot
		}
	}
	return bestSlot
}

// uploadVectorPlanDeltaParquet serializes non-empty PlanDeltaAccumulator rows into an immutable
// 5-column <delta_log_id>.parquet object under <root>/cluster_delta/<coll>/<part>/<ch>/<field>/<delta_log_id>.parquet.
func uploadVectorPlanDeltaParquet(
	ctx context.Context,
	upload func(ctx context.Context, kvs map[string][]byte) error,
	logIDAlloc allocator.Interface,
	root string,
	scope *clusteringpb.ClusterScope,
	acc *clusterutil.PlanDeltaAccumulator,
	planID int64,
) (int64, error) {
	if acc == nil || scope == nil {
		return 0, nil
	}
	rows := acc.BuildRows()
	if len(rows) == 0 {
		return 0, nil
	}
	raw, err := clusterparquet.MarshalDeltaParquet(rows, acc.MetricType(), int64(acc.Dim()))
	if err != nil {
		return 0, err
	}
	deltaLogID, err := logIDAlloc.AllocOne()
	if err != nil {
		return 0, err
	}
	deltaPath := metautil.BuildClusterDeltaPath(root, scope, deltaLogID)
	if err := upload(ctx, map[string][]byte{deltaPath: raw}); err != nil {
		return 0, err
	}
	mlog.Info(ctx, "uploaded CompactionDelta Parquet artifact",
		mlog.Int64("planID", planID),
		mlog.Int64("deltaLogID", deltaLogID),
		mlog.Int("buckets", len(rows)),
		mlog.Int("bytes", len(raw)))
	return deltaLogID, nil
}

func pruneZeroDeltaMap(in map[int64]int64) map[int64]int64 {
	if len(in) == 0 {
		return nil
	}
	out := make(map[int64]int64, len(in))
	for k, v := range in {
		if v != 0 {
			out[k] = v
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// compactionL2DeleteDeltaTracker records (-Δ) physical deletion and TTL expiration deltas
// across L2 MixCompaction, standalone SortCompaction, and BumpSchemaVersionCompaction (runFullSchemaRewrite):
//   - Normal Vector L2 segments (!is_special_group): subtracts (group_id, old_mclv[row], vec) in PlanDeltaAccumulator;
//   - G_special Vector L2 and Scalar L2 segments: decrements group_row_deltas[gid] (and null_row_deltas[gid] on NULL).
type compactionL2DeleteDeltaTracker struct {
	mu             sync.Mutex
	ckField        *schemapb.FieldSchema
	scope          *clusteringpb.ClusterScope
	isVector       bool
	specialGroupID int64
	vecByteWidth   int
	deltaAcc       *clusterutil.PlanDeltaAccumulator
	groupRowDeltas map[int64]int64
	nullRowDeltas  map[int64]int64
	changedRows    int64
}

func newCompactionL2DeleteDeltaTracker(
	plan *datapb.CompactionPlan,
	collectionID, partitionID int64,
) (*compactionL2DeleteDeltaTracker, error) {
	if plan == nil || plan.GetSchema() == nil {
		return nil, nil
	}
	hasL2Input := false
	for _, seg := range plan.GetSegmentBinlogs() {
		if seg.GetClusterGroupId() > 0 {
			hasL2Input = true
			break
		}
	}
	if !hasL2Input {
		return nil, nil
	}
	cmek, err := isCompactionPlanCMEKEnabled(plan, collectionID)
	if err != nil {
		return nil, err
	}
	if cmek {
		return nil, merr.WrapErrParameterInvalidMsg("cluster index does not support CMEK-encrypted collections yet")
	}

	var ckField *schemapb.FieldSchema
	if plan.GetClusteringKeyField() > 0 {
		ckField = typeutil.GetField(plan.GetSchema(), plan.GetClusteringKeyField())
	}
	if ckField == nil {
		ckField = clustering.ResolveExistingClusteringKeyField(plan.GetSchema())
	}
	if ckField == nil {
		for _, seg := range plan.GetSegmentBinlogs() {
			if len(seg.GetVectorClusterLogs()) > 0 {
				ckField = typeutil.GetField(plan.GetSchema(), seg.GetVectorClusterLogs()[0].GetFieldID())
				if ckField != nil {
					break
				}
			}
		}
	}
	if ckField == nil {
		return nil, nil
	}

	isVec := clusterutil.IsVectorClusterDataType(ckField.GetDataType())
	isScalar := clusterutil.IsScalarClusterDataType(ckField.GetDataType())
	if !isVec && !isScalar {
		return nil, nil
	}

	channel := plan.GetChannel()
	if channel == "" && len(plan.GetSegmentBinlogs()) > 0 {
		channel = plan.GetSegmentBinlogs()[0].GetInsertChannel()
	}
	tracker := &compactionL2DeleteDeltaTracker{
		ckField: ckField,
		scope: &clusteringpb.ClusterScope{
			CollectionId: collectionID,
			PartitionId:  partitionID,
			Channel:      channel,
			FieldId:      ckField.GetFieldID(),
		},
		isVector:       isVec,
		specialGroupID: plan.GetSpecialClusterGroupId(),
		groupRowDeltas: make(map[int64]int64),
		nullRowDeltas:  make(map[int64]int64),
	}

	if isVec {
		dim, err := typeutil.GetDim(ckField)
		if err != nil || dim <= 0 {
			return nil, merr.WrapErrDataIntegrityMsg("invalid vector clustering key dim on plan %d", plan.GetPlanID())
		}
		tracker.vecByteWidth = int(dim) * clusterutil.VectorElementBytes(ckField.GetDataType())

		hasNormalVecL2 := false
		for _, seg := range plan.GetSegmentBinlogs() {
			if seg.GetClusterGroupId() <= 0 {
				continue
			}
			if tracker.specialGroupID <= 0 || seg.GetClusterGroupId() != tracker.specialGroupID {
				hasNormalVecL2 = true
				break
			}
		}
		if hasNormalVecL2 {
			metric := plan.GetVectorClusterMetricType()
			if metric == "" {
				return nil, merr.WrapErrDataIntegrityMsg(
					"missing vector_cluster_metric_type on normal Vector L2 compaction plan %d",
					plan.GetPlanID(),
				)
			}
			acc, err := clusterutil.NewPlanDeltaAccumulator(ckField.GetDataType(), dim, metric)
			if err != nil {
				return nil, err
			}
			tracker.deltaAcc = acc
		}
	}
	return tracker, nil
}

func (tr *compactionL2DeleteDeltaTracker) RecordFilteredRow(
	seg *datapb.CompactionSegmentBinlogs,
	r storage.Record,
	row int,
) error {
	if tr == nil || seg == nil || seg.GetClusterGroupId() <= 0 {
		return nil
	}
	gid := seg.GetClusterGroupId()
	tr.mu.Lock()
	defer tr.mu.Unlock()

	if tr.isVector && (tr.specialGroupID <= 0 || gid != tr.specialGroupID) {
		oldCD := storage.GetRecordVectorClusterData(r)
		if oldCD == nil || row >= len(oldCD.Stats.ClusterIDs) {
			return merr.WrapErrDataIntegrityMsg(
				"normal Vector L2 segment %d (group %d) missing MCLV row assignment at row %d during physical delete/TTL filter",
				seg.GetSegmentID(), gid, row,
			)
		}
		col, ok := storage.TryRecordColumn(r, tr.ckField.GetFieldID())
		if !ok || col == nil {
			return merr.WrapErrDataIntegrityMsg("missing vector column %d on segment %d", tr.ckField.GetFieldID(), seg.GetSegmentID())
		}
		rawVec, isNull, err := extractCompactionDenseVector(col, row, tr.vecByteWidth)
		if err != nil {
			return err
		}
		if isNull {
			return merr.WrapErrDataIntegrityMsg("unexpected NULL vector in normal Vector L2 segment %d (group %d)", seg.GetSegmentID(), gid)
		}
		if err := tr.deltaAcc.AddRawVector(clusterutil.ClusterKey{
			GroupID:   gid,
			ClusterID: oldCD.Stats.ClusterIDs[row],
		}, rawVec, -1); err != nil {
			return err
		}
		tr.changedRows++
		return nil
	}

	// G_special Vector L2 segment or Scalar L2 segment.
	tr.groupRowDeltas[gid]--
	if isCompactionClusterKeyNull(r, tr.ckField, row) {
		tr.nullRowDeltas[gid]--
	}
	tr.changedRows++
	return nil
}

func (tr *compactionL2DeleteDeltaTracker) FinalizeWithBinlogIO(
	ctx context.Context,
	binlogIO io.BinlogIO,
	logIDAlloc allocator.Interface,
	root string,
	planResult *datapb.CompactionPlanResult,
) error {
	if tr == nil || planResult == nil {
		return nil
	}
	return tr.finalizeWithUploader(ctx, binlogIO.Upload, logIDAlloc, root, planResult)
}

func (tr *compactionL2DeleteDeltaTracker) FinalizeWithChunkManager(
	ctx context.Context,
	cm storage.ChunkManager,
	logIDAlloc allocator.Interface,
	root string,
	planResult *datapb.CompactionPlanResult,
) error {
	if tr == nil || planResult == nil {
		return nil
	}
	return tr.finalizeWithUploader(ctx, cm.MultiWrite, logIDAlloc, root, planResult)
}

func (tr *compactionL2DeleteDeltaTracker) finalizeWithUploader(
	ctx context.Context,
	upload func(ctx context.Context, kvs map[string][]byte) error,
	logIDAlloc allocator.Interface,
	root string,
	planResult *datapb.CompactionPlanResult,
) error {
	tr.mu.Lock()
	defer tr.mu.Unlock()

	if tr.deltaAcc != nil {
		deltaLogID, err := uploadVectorPlanDeltaParquet(ctx, upload, logIDAlloc, root, tr.scope, tr.deltaAcc, planResult.GetPlanID())
		if err != nil {
			return err
		}
		planResult.ClusterDeltaLogId = deltaLogID
	}
	planResult.GroupRowDeltas = pruneZeroDeltaMap(tr.groupRowDeltas)
	planResult.NullRowDeltas = pruneZeroDeltaMap(tr.nullRowDeltas)
	planResult.ChangedRows = tr.changedRows
	return nil
}
