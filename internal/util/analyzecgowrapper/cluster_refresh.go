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

package analyzecgowrapper

/*
#cgo pkg-config: milvus_core
#include <stdlib.h>
#include "clustering/cluster_refresh_c.h"
#include "common/protobuf_utils_c.h"
*/
import "C"

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"math"
	"strings"
	"sync"
	"unsafe"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// ClusterRefresh accumulates live vectors for changed groups and recomputes exact positive-only
// centroids (MCCN) + cluster counts (MCCC) while inheriting unchanged cold groups verbatim.
type ClusterRefresh struct {
	mu      sync.Mutex
	handle  C.CClusterRefresh
	count   int64
	dim     int64
	dtype   schemapb.DataType
	metric  string
}

// OpenClusterRefresh opens a positive-only centroid refresh accumulator initialized with frozen MCCN bytes.
func OpenClusterRefresh(centroidsMCCN []byte, fieldType schemapb.DataType, metric, clusterType string) (*ClusterRefresh, error) {
	hdr, _, err := clusterutil.UnmarshalCentroidsMCCN(centroidsMCCN)
	if err != nil {
		return nil, err
	}
	if hdr.DataType != fieldType {
		return nil, merr.WrapErrDataIntegrityMsg("MCCN dtype %s != fieldType %s", hdr.DataType, fieldType)
	}
	if strings.TrimSpace(metric) == "" || strings.IndexByte(metric, 0) >= 0 ||
		strings.TrimSpace(clusterType) == "" || strings.IndexByte(clusterType, 0) >= 0 {
		return nil, merr.WrapErrParameterInvalidMsg("invalid cluster refresh metric or backend")
	}
	cMetric, cType := C.CString(metric), C.CString(clusterType)
	defer C.free(unsafe.Pointer(cMetric))
	defer C.free(unsafe.Pointer(cType))
	var handle C.CClusterRefresh
	status := C.OpenClusterRefresh(
		&handle,
		(*C.uint8_t)(unsafe.Pointer(unsafe.SliceData(centroidsMCCN))),
		C.int64_t(len(centroidsMCCN)),
		C.int32_t(fieldType),
		cMetric,
		cType,
	)
	if err := HandleCStatus(&status, "open cluster refresh"); err != nil {
		return nil, err
	}
	return &ClusterRefresh{
		handle: handle,
		count:  hdr.Count,
		dim:    hdr.Dim,
		dtype:  fieldType,
		metric: metric,
	}, nil
}

// Accumulate adds a batch of live vectors and their corresponding centroid offsets [0..K-1].
func (r *ClusterRefresh) Accumulate(ctx context.Context, vectors []byte, offsets []uint32) error {
	if err := ctx.Err(); err != nil {
		return merr.Wrap(err, "cluster refresh canceled")
	}
	if r == nil {
		return merr.WrapErrServiceInternalMsg("cluster refresh handle is nil")
	}
	if len(offsets) == 0 {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.handle == nil {
		return merr.WrapErrServiceInternalMsg("cluster refresh handle is closed")
	}
	guard := segcore.NewCancellationGuard(ctx)
	defer guard.Close()
	status := C.AccumulateClusterRefresh(
		r.handle,
		(*C.uint8_t)(unsafe.Pointer(unsafe.SliceData(vectors))),
		C.int64_t(len(vectors)),
		(*C.uint32_t)(unsafe.Pointer(unsafe.SliceData(offsets))),
		C.int64_t(len(offsets)),
		guard.Source(),
	)
	if err := HandleCStatus(&status, "accumulate cluster refresh"); err != nil {
		return err
	}
	return ctx.Err()
}

type ClusterRefreshResult struct {
	CentroidsMCCN  []byte
	NextCounts     []int64
	CentroidsMoved bool
}

// Finalize computes exact new MCCN centroids and MCCC counts.
// changedMask[k] == true recomputes cluster k from accumulated positive live vectors (0 if empty -> keeps old centroid);
// changedMask[k] == false inherits old centroid and baseCounts[k] verbatim.
func (r *ClusterRefresh) Finalize(ctx context.Context, changedMask []bool, baseCounts []int64) (*ClusterRefreshResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, merr.Wrap(err, "cluster refresh finalize canceled")
	}
	if r == nil {
		return nil, merr.WrapErrServiceInternalMsg("cluster refresh handle is nil")
	}
	if int64(len(changedMask)) != r.count || int64(len(baseCounts)) != r.count {
		return nil, merr.WrapErrDataIntegrityMsg("cluster refresh finalize length mismatch")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.handle == nil {
		return nil, merr.WrapErrServiceInternalMsg("cluster refresh handle is closed")
	}
	maskBytes := make([]uint8, len(changedMask))
	for i, b := range changedMask {
		if b {
			maskBytes[i] = 1
		}
	}
	nextCounts := make([]int64, len(baseCounts))
	var moved C.uint8_t
	var outPtr *C.uint8_t
	var outSize C.int64_t
	status := C.FinalizeClusterRefresh(
		r.handle,
		(*C.uint8_t)(unsafe.Pointer(unsafe.SliceData(maskBytes))),
		(*C.int64_t)(unsafe.Pointer(unsafe.SliceData(baseCounts))),
		C.int64_t(len(baseCounts)),
		&outPtr,
		&outSize,
		(*C.int64_t)(unsafe.Pointer(unsafe.SliceData(nextCounts))),
		&moved,
	)
	if outPtr != nil {
		defer C.free(unsafe.Pointer(outPtr))
	}
	if err := HandleCStatus(&status, "finalize cluster refresh"); err != nil {
		return nil, err
	}
	if outPtr == nil || outSize <= 0 {
		return nil, merr.WrapErrDataIntegrityMsg("empty finalized MCCN output")
	}
	outBytes := make([]byte, int(outSize))
	copy(outBytes, unsafe.Slice((*byte)(unsafe.Pointer(outPtr)), int(outSize)))
	return &ClusterRefreshResult{
		CentroidsMCCN:  outBytes,
		NextCounts:     nextCounts,
		CentroidsMoved: moved != 0,
	}, nil
}

func (r *ClusterRefresh) Close() {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.handle != nil {
		C.DeleteClusterRefresh(r.handle)
		r.handle = nil
	}
}

// ClusterAssigner wraps stateless Knowhere ClusterNode::AssignWithDistance(MCCN)
// for single-stage ClusterShuffleCompaction without AnalyzeTask or intermediate Parquet.
type ClusterAssigner struct {
	mu     sync.Mutex
	handle C.CClusterAssigner
	dim    int64
	width  int
}

func OpenClusterAssigner(centroidsMCCN []byte, fieldType schemapb.DataType, metric, clusterType string, params map[string]string) (*ClusterAssigner, error) {
	hdr, _, err := clusterutil.UnmarshalCentroidsMCCN(centroidsMCCN)
	if err != nil {
		return nil, err
	}
	if hdr.DataType != fieldType {
		return nil, merr.WrapErrDataIntegrityMsg("MCCN dtype %s != fieldType %s", hdr.DataType, fieldType)
	}
	if strings.TrimSpace(metric) == "" || strings.IndexByte(metric, 0) >= 0 ||
		strings.TrimSpace(clusterType) == "" || strings.IndexByte(clusterType, 0) >= 0 {
		return nil, merr.WrapErrParameterInvalidMsg("invalid cluster assigner metric or backend")
	}
	if params == nil {
		params = map[string]string{}
	}
	configBytes, err := json.Marshal(params)
	if err != nil {
		return nil, merr.WrapErrSerializationFailed(err, "cluster assigner params")
	}
	cMetric, cType, cParams := C.CString(metric), C.CString(clusterType), C.CString(string(configBytes))
	defer C.free(unsafe.Pointer(cMetric))
	defer C.free(unsafe.Pointer(cType))
	defer C.free(unsafe.Pointer(cParams))
	var handle C.CClusterAssigner
	status := C.OpenClusterAssigner(
		&handle,
		(*C.uint8_t)(unsafe.Pointer(unsafe.SliceData(centroidsMCCN))),
		C.int64_t(len(centroidsMCCN)),
		C.int32_t(fieldType),
		cMetric,
		cType,
		cParams,
	)
	if err := HandleCStatus(&status, "open cluster assigner"); err != nil {
		return nil, err
	}
	return &ClusterAssigner{
		handle: handle,
		dim:    hdr.Dim,
		width:  clusterutil.MCCNElementBytes(fieldType),
	}, nil
}

// Assign computes nearest centroid offsets [0..K-1] and distances for a contiguous batch of rows.
func (a *ClusterAssigner) Assign(ctx context.Context, vectors []byte, rows int) ([]uint32, []float32, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, merr.Wrap(err, "cluster assignment canceled")
	}
	if a == nil {
		return nil, nil, merr.WrapErrServiceInternalMsg("cluster assigner handle is nil")
	}
	if rows == 0 {
		return nil, nil, nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.handle == nil {
		return nil, nil, merr.WrapErrServiceInternalMsg("cluster assigner handle is closed")
	}
	offsets := make([]uint32, rows)
	distances := make([]float32, rows)
	guard := segcore.NewCancellationGuard(ctx)
	defer guard.Close()
	status := C.AssignClusterVectors(
		a.handle,
		(*C.uint8_t)(unsafe.Pointer(unsafe.SliceData(vectors))),
		C.int64_t(len(vectors)),
		C.int64_t(rows),
		(*C.uint32_t)(unsafe.Pointer(unsafe.SliceData(offsets))),
		(*C.float)(unsafe.Pointer(unsafe.SliceData(distances))),
		guard.Source(),
	)
	if err := HandleCStatus(&status, "assign cluster vectors"); err != nil {
		return nil, nil, err
	}
	return offsets, distances, ctx.Err()
}

func (a *ClusterAssigner) Close() {
	if a == nil {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.handle != nil {
		C.DeleteClusterAssigner(a.handle)
		a.handle = nil
	}
}

func mccnElement(payload []byte, dtype schemapb.DataType, dim, row, col int) float64 {
	idx := row*dim + col
	switch dtype {
	case schemapb.DataType_FloatVector:
		return float64(math.Float32frombits(binary.LittleEndian.Uint32(payload[idx*4:])))
	case schemapb.DataType_Float16Vector:
		return float64(typeutil.Float16BytesToFloat32(payload[idx*2 : idx*2+2]))
	case schemapb.DataType_BFloat16Vector:
		return float64(typeutil.BFloat16BytesToFloat32(payload[idx*2 : idx*2+2]))
	default:
		return 0
	}
}

// ComputeGroupCentroidDriftMCCN computes per-group RMS relative centroid displacement
// between two MCCN binary centroid files, normalized by RMS dispersion of prev.
func ComputeGroupCentroidDriftMCCN(prevMCCN, nextMCCN []byte, groupIDs []int64) (map[int64]float64, error) {
	prevHdr, prevPayload, err := clusterutil.UnmarshalCentroidsMCCN(prevMCCN)
	if err != nil {
		return nil, err
	}
	nextHdr, nextPayload, err := clusterutil.UnmarshalCentroidsMCCN(nextMCCN)
	if err != nil {
		return nil, err
	}
	k := len(groupIDs)
	if k == 0 || prevHdr.Count != int64(k) || nextHdr.Count != int64(k) ||
		prevHdr.Dim != nextHdr.Dim || prevHdr.DataType != nextHdr.DataType ||
		prevHdr.Dim <= 0 || prevHdr.Dim > math.MaxInt32 {
		return nil, merr.WrapErrDataIntegrityMsg("invalid MCCN centroid drift comparison shape")
	}
	d := int(prevHdr.Dim)
	dtype := prevHdr.DataType
	mean := make([]float64, d)
	var maxPrevNormSq, maxNextNormSq float64
	for i := 0; i < k; i++ {
		var prevSq, nextSq float64
		for j := 0; j < d; j++ {
			pv := mccnElement(prevPayload, dtype, d, i, j)
			nv := mccnElement(nextPayload, dtype, d, i, j)
			mean[j] += pv
			prevSq += pv * pv
			nextSq += nv * nv
		}
		if prevSq > maxPrevNormSq {
			maxPrevNormSq = prevSq
		}
		if nextSq > maxNextNormSq {
			maxNextNormSq = nextSq
		}
	}
	invK := 1.0 / float64(k)
	for j := range mean {
		mean[j] *= invK
	}
	var varSum float64
	for i := 0; i < k; i++ {
		for j := 0; j < d; j++ {
			diff := mccnElement(prevPayload, dtype, d, i, j) - mean[j]
			varSum += diff * diff
		}
	}
	scale := math.Sqrt(varSum * invK)
	if scale <= 1e-12 {
		scale = math.Sqrt(maxPrevNormSq)
	}
	if scale <= 1e-12 {
		scale = math.Sqrt(maxNextNormSq)
	}
	if scale <= 1e-12 {
		scale = 1.0
	}
	invScaleSq := 1.0 / (scale * scale)

	groupSqSum := make(map[int64]float64)
	groupCount := make(map[int64]int)
	for i, gid := range groupIDs {
		var distSq float64
		for j := 0; j < d; j++ {
			delta := mccnElement(nextPayload, dtype, d, i, j) - mccnElement(prevPayload, dtype, d, i, j)
			distSq += delta * delta
		}
		groupSqSum[gid] += distSq * invScaleSq
		groupCount[gid]++
	}
	out := make(map[int64]float64, len(groupCount))
	for gid, n := range groupCount {
		v := math.Sqrt(groupSqSum[gid] / float64(n))
		if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
			v = 0
		}
		out[gid] = v
	}
	return out, nil
}

// AdvanceGroupCumulativeDrift accumulates stepDrift onto expected's group_cumulative_drift
// and returns (updatedDriftMap, driftedGroupIDs) where driftedGroupIDs are groups whose
// cumulative drift reached tolerance (resetting their cumulative drift to 0 so MeasureClusterScore runs).
func AdvanceGroupCumulativeDrift(
	expected *clusteringpb.ClusterStatsSnapshot,
	stepDrift map[int64]float64,
	groupIDs []int64,
	tolerance float64,
) (map[int64]float64, []int64) {
	cumOut := make(map[int64]float64)
	var drifted []int64
	seen := make(map[int64]struct{})
	prevMap := expected.GetVector().GetGroupCumulativeDrift()
	for _, gid := range groupIDs {
		if gid <= 0 {
			continue
		}
		if _, ok := seen[gid]; ok {
			continue
		}
		seen[gid] = struct{}{}
		prevCum := prevMap[gid]
		if math.IsNaN(prevCum) || math.IsInf(prevCum, 0) || prevCum < 0 {
			prevCum = 0
		}
		delta := stepDrift[gid]
		if math.IsNaN(delta) || math.IsInf(delta, 0) || delta < 0 {
			delta = 0
		}
		nextCum := prevCum + delta
		if (tolerance <= 0 && delta > 0) || (tolerance > 0 && nextCum >= tolerance) {
			drifted = append(drifted, gid)
			cumOut[gid] = 0
		} else {
			cumOut[gid] = nextCum
		}
	}
	return cumOut, drifted
}
