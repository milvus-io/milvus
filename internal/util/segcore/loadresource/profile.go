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

package loadresource

/*
#cgo pkg-config: milvus_core
#include "segcore/load_index_c.h"
#include "segcore/segment_resource_c.h"
*/
import "C"

import (
	"context"
	"math"

	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// LoadResource counts memory and disk in bytes.
type LoadResource struct {
	MemorySize uint64
	DiskSize   uint64
}

func (r *LoadResource) Add(resource LoadResource) {
	r.MemorySize += resource.MemorySize
	r.DiskSize += resource.DiskSize
}

func (r *LoadResource) Sub(resource LoadResource) {
	r.MemorySize -= resource.MemorySize
	r.DiskSize -= resource.DiskSize
}

func (r *LoadResource) IsZero() bool {
	return r.MemorySize == 0 && r.DiskSize == 0
}

// GetSharedLoadOverheadLimit reads node-wide limits once per shared admission.
func GetSharedLoadOverheadLimit() (LoadResource, error) {
	var limit C.CLoadResourceUsage
	status := C.GetSharedLoadOverheadLimit(&limit)
	if err := consumeCStatus(&status); err != nil {
		return LoadResource{}, err
	}
	return LoadResource{MemorySize: uint64(limit.memory_bytes), DiskSize: uint64(limit.disk_bytes)}, nil
}

func (r LoadResource) cUsage() C.CResourceUsage {
	return C.CResourceUsage{memory_bytes: C.int64_t(r.MemorySize), disk_bytes: C.int64_t(r.DiskSize)}
}

// TryReserve attempts eviction without queueing for cache quota. A capacity
// refusal returns false with no error. Only successful reservations need Release.
func TryReserve(ctx context.Context, resource LoadResource) (bool, error) {
	if resource.MemorySize > math.MaxInt64 || resource.DiskSize > math.MaxInt64 {
		return false, merr.WrapErrSegmentRequestResourceFailed("memory/disk", "load estimate exceeds signed cache resource range")
	}
	var reserved C.bool
	status := C.TryReserveLoadingResource(resource.cUsage(), &reserved)
	if err := consumeCStatus(&status); err != nil {
		mlog.Warn(ctx, "CStatus returns err", mlog.Err(err), mlog.String("extra", "reserve loading resource"))
		return false, err
	}
	return bool(reserved), nil
}

// Release returns the exact amount previously accepted by TryReserve.
func Release(resource LoadResource) {
	// TODO: Return the native release status for cleanup metrics. A partial release cannot be retried safely.
	C.ReleaseLoadingResource(resource.cUsage())
}
