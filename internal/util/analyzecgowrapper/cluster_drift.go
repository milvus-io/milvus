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
#include "clustering/cluster_drift_c.h"
*/
import "C"

import (
	"context"
	"math"
	"runtime"
	"strings"
	"sync"
	"unsafe"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// ClusterDrift owns one immutable centroid table and separate Positive/Negative
// partial sums for a contiguous range of snapshot offsets. Release it with Close.
type ClusterDrift struct {
	mu          sync.Mutex
	handle      C.CClusterDrift
	bucketCount uint32
	dataType    schemapb.DataType
	metric      string
}

// OpenClusterDrift copies the frozen typed centroid file into the backend.
// Rows accumulated on this handle must belong to [firstOffset,firstOffset+bucketCount).
func OpenClusterDrift(centroids []byte, fieldType schemapb.DataType, metric, clusterType string, firstOffset, bucketCount uint32) (*ClusterDrift, error) {
	if len(centroids) == 0 || bucketCount == 0 || metric == "" || clusterType == "" || strings.IndexByte(metric, 0) >= 0 || strings.IndexByte(clusterType, 0) >= 0 {
		return nil, merr.WrapErrParameterInvalidMsg("invalid frozen cluster drift inputs")
	}
	cMetric, cType := C.CString(metric), C.CString(clusterType)
	defer C.free(unsafe.Pointer(cMetric))
	defer C.free(unsafe.Pointer(cType))
	var handle C.CClusterDrift
	status := C.OpenClusterDrift(&handle, (*C.uint8_t)(unsafe.SliceData(centroids)), C.int64_t(len(centroids)),
		C.int32_t(fieldType), cMetric, cType, C.uint32_t(firstOffset), C.uint32_t(bucketCount))
	if err := HandleCStatus(&status, "open cluster drift shard"); err != nil {
		return nil, err
	}
	result := &ClusterDrift{handle: handle, bucketCount: bucketCount, dataType: fieldType, metric: metric}
	runtime.SetFinalizer(result, func(shard *ClusterDrift) { _ = shard.Close() })
	return result, nil
}

// Accumulate atomically merges one batch of positive (inserted/migrated-in) vectors.
func (d *ClusterDrift) Accumulate(ctx context.Context, vectors []byte, offsets []uint32) error {
	return d.accumulate(ctx, vectors, offsets, false)
}

// AccumulateNegative atomically merges one batch of negative (deleted/expired/migrated-out) vectors.
func (d *ClusterDrift) AccumulateNegative(ctx context.Context, vectors []byte, offsets []uint32) error {
	return d.accumulate(ctx, vectors, offsets, true)
}

func (d *ClusterDrift) accumulate(ctx context.Context, vectors []byte, offsets []uint32, negative bool) error {
	if d == nil {
		return merr.WrapErrParameterInvalidMsg("missing cluster drift shard")
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if d.handle == nil {
		return merr.WrapErrServiceInternalMsg("cluster drift shard is closed")
	}
	var isNeg C.uint8_t
	if negative {
		isNeg = 1
	}
	guard := segcore.NewCancellationGuard(ctx)
	defer guard.Close()
	status := C.AccumulateClusterDrift(d.handle, (*C.uint8_t)(unsafe.SliceData(vectors)), C.int64_t(len(vectors)),
		(*C.uint32_t)(unsafe.Pointer(unsafe.SliceData(offsets))), C.int64_t(len(offsets)), isNeg, guard.Source())
	if err := HandleCStatus(&status, "accumulate cluster drift rows"); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return err
	}
	return nil
}

// ExportPartial copies both Positive and Negative CentroidPartials from the native handle.
func (d *ClusterDrift) ExportPartial(topologyVersion int64) (*clusterutil.DriftPartial, error) {
	if d == nil {
		return nil, merr.WrapErrParameterInvalidMsg("missing cluster drift shard")
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.handle == nil {
		return nil, merr.WrapErrServiceInternalMsg("cluster drift shard is closed")
	}
	var posBuckets, negBuckets C.uint32_t
	var dim C.int64_t
	status := C.GetClusterDriftPartialSize(d.handle, &posBuckets, &negBuckets, &dim)
	if err := HandleCStatus(&status, "get cluster drift partial size"); err != nil {
		return nil, err
	}
	out := &clusterutil.DriftPartial{
		TopologyVersion: topologyVersion,
		CentroidCount:   d.bucketCount,
		Dim:             uint32(dim),
		DataType:        d.dataType,
		MetricType:      d.metric,
	}
	if posBuckets == 0 && negBuckets == 0 {
		return out, nil
	}
	if posBuckets > 0 {
		out.Positive = clusterutil.BucketSumTable{
			Offsets: make([]uint32, int(posBuckets)),
			Counts:  make([]uint64, int(posBuckets)),
			Sums:    make([]float64, int(posBuckets)*int(dim)),
		}
	}
	if negBuckets > 0 {
		out.Negative = clusterutil.BucketSumTable{
			Offsets: make([]uint32, int(negBuckets)),
			Counts:  make([]uint64, int(negBuckets)),
			Sums:    make([]float64, int(negBuckets)*int(dim)),
		}
	}
	status = C.ReadClusterDriftPartial(d.handle,
		(*C.uint32_t)(unsafe.Pointer(unsafe.SliceData(out.Positive.Offsets))),
		(*C.uint64_t)(unsafe.Pointer(unsafe.SliceData(out.Positive.Counts))),
		(*C.double)(unsafe.Pointer(unsafe.SliceData(out.Positive.Sums))),
		posBuckets,
		(*C.uint32_t)(unsafe.Pointer(unsafe.SliceData(out.Negative.Offsets))),
		(*C.uint64_t)(unsafe.Pointer(unsafe.SliceData(out.Negative.Counts))),
		(*C.double)(unsafe.Pointer(unsafe.SliceData(out.Negative.Sums))),
		negBuckets,
		dim)
	if err := HandleCStatus(&status, "read cluster drift partial"); err != nil {
		return nil, err
	}
	return out, nil
}

// MergePartial merges a previously exported dual-track DriftPartial into this shard.
func (d *ClusterDrift) MergePartial(p *clusterutil.DriftPartial) error {
	if d == nil || p == nil {
		return merr.WrapErrParameterInvalidMsg("missing cluster drift shard or partial")
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.handle == nil {
		return merr.WrapErrServiceInternalMsg("cluster drift shard is closed")
	}
	if p.Empty() {
		return nil
	}
	if len(p.Positive.Offsets) != len(p.Positive.Counts) || len(p.Positive.Sums) != len(p.Positive.Offsets)*int(p.Dim) ||
		len(p.Negative.Offsets) != len(p.Negative.Counts) || len(p.Negative.Sums) != len(p.Negative.Offsets)*int(p.Dim) {
		return merr.WrapErrParameterInvalidMsg("mismatched drift partial slices")
	}
	status := C.MergeClusterDriftPartial(d.handle,
		(*C.uint32_t)(unsafe.Pointer(unsafe.SliceData(p.Positive.Offsets))),
		(*C.uint64_t)(unsafe.Pointer(unsafe.SliceData(p.Positive.Counts))),
		(*C.double)(unsafe.Pointer(unsafe.SliceData(p.Positive.Sums))),
		C.uint32_t(len(p.Positive.Offsets)),
		(*C.uint32_t)(unsafe.Pointer(unsafe.SliceData(p.Negative.Offsets))),
		(*C.uint64_t)(unsafe.Pointer(unsafe.SliceData(p.Negative.Counts))),
		(*C.double)(unsafe.Pointer(unsafe.SliceData(p.Negative.Sums))),
		C.uint32_t(len(p.Negative.Offsets)),
		C.int64_t(p.Dim))
	return HandleCStatus(&status, "merge cluster drift partial")
}

// FinalizeResult holds the output of FinalizeClusterDrift.
type FinalizeResult struct {
	Centroids      *clusteringpb.ClusteringCentroidsStats
	NextCounts     []int64
	DegradedFlags  []bool
	CentroidsMoved bool
}

// Finalize uses historical L2 counts and minSurviveRatio alpha to compute updated
// centroids, updated counts, and degraded bucket flags (buckets that fell back
// to convex combination due to heavy deletion).
func (d *ClusterDrift) Finalize(ctx context.Context, historical []int64, minSurviveRatio float64) (*FinalizeResult, error) {
	if d == nil {
		return nil, merr.WrapErrParameterInvalidMsg("missing cluster drift shard")
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if d.handle == nil || uint64(len(historical)) != uint64(d.bucketCount) {
		return nil, merr.WrapErrParameterInvalidMsg("invalid cluster drift finalize shape or handle")
	}
	result := C.CreateProtoLayout()
	defer C.ReleaseProtoLayout(result)
	nextCounts := make([]int64, len(historical))
	degradedRaw := make([]uint8, len(historical))
	var changed C.uint8_t
	status := C.FinalizeClusterDrift(
		d.handle,
		(*C.int64_t)(unsafe.Pointer(unsafe.SliceData(historical))),
		C.int64_t(len(historical)),
		C.double(minSurviveRatio),
		result,
		(*C.int64_t)(unsafe.Pointer(unsafe.SliceData(nextCounts))),
		(*C.uint8_t)(unsafe.Pointer(unsafe.SliceData(degradedRaw))),
		&changed,
	)
	if err := HandleCStatus(&status, "finalize cluster drift candidate"); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if result.blob == nil || result.size == 0 || uint64(result.size) > math.MaxInt32 {
		return nil, merr.WrapErrDataIntegrityMsg("invalid cluster drift result size")
	}
	var candidate clusteringpb.ClusteringCentroidsStats
	if err := proto.Unmarshal(unsafe.Slice((*byte)(result.blob), int(result.size)), &candidate); err != nil {
		return nil, merr.WrapErrDataIntegrity(err, "decode centroid candidate")
	}
	if len(candidate.Centroids) != len(historical) {
		return nil, merr.WrapErrDataIntegrityMsg("cluster drift candidate count differs from shard")
	}
	degraded := make([]bool, len(degradedRaw))
	for i, flag := range degradedRaw {
		degraded[i] = flag != 0
	}
	return &FinalizeResult{
		Centroids:      &candidate,
		NextCounts:     nextCounts,
		DegradedFlags:  degraded,
		CentroidsMoved: changed != 0,
	}, nil
}

func (d *ClusterDrift) Close() error {
	if d == nil {
		return nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.handle != nil {
		C.DeleteClusterDrift(d.handle)
		d.handle = nil
	}
	runtime.SetFinalizer(d, nil)
	return nil
}

func centroidElement(v *schemapb.VectorField, dtype schemapb.DataType, dim, j int) (float64, error) {
	if v == nil || v.GetDim() != int64(dim) {
		return 0, merr.WrapErrDataIntegrityMsg("invalid centroid vector dimension")
	}
	switch dtype {
	case schemapb.DataType_FloatVector:
		data := v.GetFloatVector().GetData()
		if len(data) != dim {
			return 0, merr.WrapErrDataIntegrityMsg("invalid float centroid length %d, expected %d", len(data), dim)
		}
		return float64(data[j]), nil
	case schemapb.DataType_Float16Vector:
		raw := v.GetFloat16Vector()
		if len(raw) != dim*2 {
			return 0, merr.WrapErrDataIntegrityMsg("invalid float16 centroid byte length %d, expected %d", len(raw), dim*2)
		}
		return float64(typeutil.Float16BytesToFloat32(raw[j*2 : j*2+2])), nil
	case schemapb.DataType_BFloat16Vector:
		raw := v.GetBfloat16Vector()
		if len(raw) != dim*2 {
			return 0, merr.WrapErrDataIntegrityMsg("invalid bfloat16 centroid byte length %d, expected %d", len(raw), dim*2)
		}
		return float64(typeutil.BFloat16BytesToFloat32(raw[j*2 : j*2+2])), nil
	default:
		return 0, merr.WrapErrParameterInvalidMsg("unsupported centroid vector type %s", dtype)
	}
}

// ComputeGroupCentroidDrift computes per-group RMS relative centroid displacement
// between prev and next, normalized by the RMS dispersion of prev's centroids
// (falling back to centroid norm when K == 1 or centroids coincide).
func ComputeGroupCentroidDrift(prev, next *clusteringpb.ClusteringCentroidsStats, dtype schemapb.DataType, dim int64, groupIDs []int64) (map[int64]float64, error) {
	k := len(groupIDs)
	if k == 0 || dim <= 0 || dim > math.MaxInt32 || prev == nil || next == nil ||
		len(prev.GetCentroids()) != k || len(next.GetCentroids()) != k {
		return nil, merr.WrapErrDataIntegrityMsg("invalid centroid drift comparison shape")
	}
	d := int(dim)
	mean := make([]float64, d)
	var maxPrevNormSq, maxNextNormSq float64
	for i := 0; i < k; i++ {
		var prevSq, nextSq float64
		for j := 0; j < d; j++ {
			pv, err := centroidElement(prev.Centroids[i], dtype, d, j)
			if err != nil {
				return nil, err
			}
			nv, err := centroidElement(next.Centroids[i], dtype, d, j)
			if err != nil {
				return nil, err
			}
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
			pv, _ := centroidElement(prev.Centroids[i], dtype, d, j)
			diff := pv - mean[j]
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
			pv, _ := centroidElement(prev.Centroids[i], dtype, d, j)
			nv, _ := centroidElement(next.Centroids[i], dtype, d, j)
			delta := nv - pv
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

// InitialGroupScoreVersions returns the R0 group->version map assigning every
// group in groupIDs to snapshotVersion.
func InitialGroupScoreVersions(snapshotVersion int64, groupIDs []int64) map[int64]int64 {
	out := make(map[int64]int64)
	for _, gid := range groupIDs {
		if gid > 0 {
			out[gid] = snapshotVersion
		}
	}
	return out
}

// AdvanceGroupScoreVersions accumulates stepDrift onto expected's cumulative
// group drift and only advances group_score_versions[gid] to candidateVersion
// once cumulative drift reaches tolerance (or on any non-zero drift when tolerance <= 0).
func AdvanceGroupScoreVersions(expected *clusteringpb.ClusterStatsSnapshot, candidateVersion int64, stepDrift map[int64]float64, groupIDs []int64, tolerance float64) (map[int64]float64, map[int64]int64) {
	return AdvanceGroupScoreVersionsWithDegraded(expected, candidateVersion, stepDrift, groupIDs, tolerance, nil)
}

// AdvanceGroupScoreVersionsWithDegraded behaves like AdvanceGroupScoreVersions
// and additionally forces group_score_versions[gid] = candidateVersion for any
// group containing a bucket whose heavy-deletion fallback triggered.
func AdvanceGroupScoreVersionsWithDegraded(
	expected *clusteringpb.ClusterStatsSnapshot,
	candidateVersion int64,
	stepDrift map[int64]float64,
	groupIDs []int64,
	tolerance float64,
	degradedGroups map[int64]bool,
) (map[int64]float64, map[int64]int64) {
	cumOut := make(map[int64]float64)
	verOut := make(map[int64]int64)
	seen := make(map[int64]struct{})
	for _, gid := range groupIDs {
		if gid <= 0 {
			continue
		}
		if _, ok := seen[gid]; ok {
			continue
		}
		seen[gid] = struct{}{}
		prevVer := clusterutil.EffectiveGroupScoreVersion(expected, gid)
		prevCum := expected.GetGroupCumulativeDrift()[gid]
		if math.IsNaN(prevCum) || math.IsInf(prevCum, 0) || prevCum < 0 {
			prevCum = 0
		}
		delta := stepDrift[gid]
		if math.IsNaN(delta) || math.IsInf(delta, 0) || delta < 0 {
			delta = 0
		}
		if degradedGroups[gid] {
			verOut[gid] = candidateVersion
			cumOut[gid] = 0
			continue
		}
		nextCum := prevCum + delta
		if tolerance <= 0 {
			if delta > 0 {
				verOut[gid] = candidateVersion
			} else {
				verOut[gid] = prevVer
			}
			cumOut[gid] = 0
			continue
		}
		if nextCum >= tolerance {
			verOut[gid] = candidateVersion
			cumOut[gid] = 0
		} else {
			verOut[gid] = prevVer
			cumOut[gid] = nextCum
		}
	}
	return cumOut, verOut
}
