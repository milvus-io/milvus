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
)

// ClusterDrift owns one immutable centroid table and the surviving L1 partial
// sums for a contiguous range of snapshot offsets. Release it with Close.
type ClusterDrift struct {
	mu          sync.Mutex
	handle      C.CClusterDrift
	bucketCount uint32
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
	result := &ClusterDrift{handle: handle, bucketCount: bucketCount}
	runtime.SetFinalizer(result, func(shard *ClusterDrift) { _ = shard.Close() })
	return result, nil
}

// Accumulate atomically merges one batch of surviving L1 vectors.
func (d *ClusterDrift) Accumulate(ctx context.Context, vectors []byte, offsets []uint32) error {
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
	guard := segcore.NewCancellationGuard(ctx)
	defer guard.Close()
	status := C.AccumulateClusterDrift(d.handle, (*C.uint8_t)(unsafe.SliceData(vectors)), C.int64_t(len(vectors)),
		(*C.uint32_t)(unsafe.Pointer(unsafe.SliceData(offsets))), C.int64_t(len(offsets)), guard.Source())
	if err := HandleCStatus(&status, "accumulate surviving L1 rows"); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return err
	}
	return nil
}

// ExportPartial copies the accumulated CentroidPartial from the native handle.
func (d *ClusterDrift) ExportPartial() (*clusterutil.DriftPartial, error) {
	if d == nil {
		return nil, merr.WrapErrParameterInvalidMsg("missing cluster drift shard")
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.handle == nil {
		return nil, merr.WrapErrServiceInternalMsg("cluster drift shard is closed")
	}
	var buckets C.uint32_t
	var dim C.int64_t
	status := C.GetClusterDriftPartialSize(d.handle, &buckets, &dim)
	if err := HandleCStatus(&status, "get cluster drift partial size"); err != nil {
		return nil, err
	}
	out := &clusterutil.DriftPartial{Dim: int64(dim)}
	if buckets == 0 {
		return out, nil
	}
	out.Offsets = make([]uint32, int(buckets))
	out.Counts = make([]uint64, int(buckets))
	out.Sums = make([]float64, int(buckets)*int(dim))
	status = C.ReadClusterDriftPartial(d.handle,
		(*C.uint32_t)(unsafe.Pointer(unsafe.SliceData(out.Offsets))),
		(*C.uint64_t)(unsafe.Pointer(unsafe.SliceData(out.Counts))),
		(*C.double)(unsafe.Pointer(unsafe.SliceData(out.Sums))),
		buckets, dim)
	if err := HandleCStatus(&status, "read cluster drift partial"); err != nil {
		return nil, err
	}
	return out, nil
}

// MergePartial merges a previously exported DriftPartial into this shard.
func (d *ClusterDrift) MergePartial(p *clusterutil.DriftPartial) error {
	if d == nil || p == nil {
		return merr.WrapErrParameterInvalidMsg("missing cluster drift shard or partial")
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.handle == nil {
		return merr.WrapErrServiceInternalMsg("cluster drift shard is closed")
	}
	if len(p.Offsets) == 0 {
		return nil
	}
	if len(p.Offsets) != len(p.Counts) || len(p.Sums) != len(p.Offsets)*int(p.Dim) {
		return merr.WrapErrParameterInvalidMsg("mismatched drift partial slices")
	}
	status := C.MergeClusterDriftPartial(d.handle,
		(*C.uint32_t)(unsafe.Pointer(unsafe.SliceData(p.Offsets))),
		(*C.uint64_t)(unsafe.Pointer(unsafe.SliceData(p.Counts))),
		(*C.double)(unsafe.Pointer(unsafe.SliceData(p.Sums))),
		C.uint32_t(len(p.Offsets)), C.int64_t(p.Dim))
	return HandleCStatus(&status, "merge cluster drift partial")
}

// Finalize uses historical L2 counts for this shard and returns the updated centroids.
func (d *ClusterDrift) Finalize(ctx context.Context, historical []int64) (*clusteringpb.ClusteringCentroidsStats, bool, error) {
	if d == nil {
		return nil, false, merr.WrapErrParameterInvalidMsg("missing cluster drift shard")
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if d.handle == nil || uint64(len(historical)) != uint64(d.bucketCount) {
		return nil, false, merr.WrapErrParameterInvalidMsg("invalid cluster drift finalize shape or handle")
	}
	result := C.CreateProtoLayout()
	defer C.ReleaseProtoLayout(result)
	var changed C.uint8_t
	status := C.FinalizeClusterDrift(d.handle, (*C.int64_t)(unsafe.Pointer(unsafe.SliceData(historical))), C.int64_t(len(historical)), result, &changed)
	if err := HandleCStatus(&status, "finalize cluster drift candidate"); err != nil {
		return nil, false, err
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if result.blob == nil || result.size == 0 || uint64(result.size) > math.MaxInt32 {
		return nil, false, merr.WrapErrDataIntegrityMsg("invalid cluster drift result size")
	}
	var candidate clusteringpb.ClusteringCentroidsStats
	if err := proto.Unmarshal(unsafe.Slice((*byte)(result.blob), int(result.size)), &candidate); err != nil {
		return nil, false, merr.WrapErrDataIntegrity(err, "decode centroid candidate")
	}
	if len(candidate.Centroids) != len(historical) {
		return nil, false, merr.WrapErrDataIntegrityMsg("cluster drift candidate count differs from shard")
	}
	return &candidate, changed != 0, nil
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
