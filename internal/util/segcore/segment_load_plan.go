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

package segcore

/*
#cgo pkg-config: milvus_core
#include "segcore/segment_c.h"
*/
import "C"

import (
	"context"
	"runtime"
	"unsafe"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/cgo"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/internal/util/segcore/loadresource"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// SegmentLoadPlan owns native planning metadata. The caller must keep the
// segment pinned through Execute and Close; these methods are not concurrent.
type SegmentLoadPlan struct {
	handle C.CSegmentLoadPlan
	SegmentLoadEstimate
}

// SegmentLoadEstimate contains only values. Admission can inspect it without
// receiving a handle that could execute or release the native plan.
type SegmentLoadEstimate struct {
	// HasIndexLoads includes new and replacement indexes, not retained indexes.
	HasIndexLoads bool
	// AddedUsage is the unfiltered size of new native allocations before retiring old
	// resources. Timestamp and interim index estimates are accounted separately.
	AddedUsage loadresource.LoadResource
	// SharedOverhead is uncapped demand, excluded from NativeLoading.
	SharedOverhead loadresource.LoadResource
	// NativeLoading contains private native costs after applying tiered policy.
	NativeLoading loadresource.SegmentResourceUsage
	// DeltaDataExpansionFactor is captured with the native estimate for the same admission.
	DeltaDataExpansionFactor float64
	scratchGeneration        uint64
}

// ScratchEstimateStale reports whether the private buffer estimate may have changed.
func (e SegmentLoadEstimate) ScratchEstimateStale() bool {
	return initcore.LoadScratchChangedSince(e.scratchGeneration)
}

// PrepareSegmentLoadPlan uses the layout captured by NewSegment for initial load.
func PrepareSegmentLoadPlan(ctx context.Context, segment CSegment) (*SegmentLoadPlan, error) {
	return prepareSegmentLoadPlan(ctx, segment, nil)
}

// PrepareReadStateLoadPlan captures the same immutable collection scope as Reopen.
// The caller keeps the collection and private segment alive through execution.
func PrepareReadStateLoadPlan(ctx context.Context, segment CSegment, req *ReopenRequest) (*SegmentLoadPlan, error) {
	if req == nil || req.Collection == nil || req.LoadInfo == nil {
		return nil, merr.WrapErrServiceInternalMsg("read state load plan requires collection and load info")
	}
	return prepareSegmentLoadPlan(ctx, segment, req)
}

func prepareSegmentLoadPlan(ctx context.Context, segment CSegment, scope *ReopenRequest) (*SegmentLoadPlan, error) {
	var loadBlob []byte
	var loadPtr *C.uint8_t
	var manifest *packed.LoadManifest
	var collection C.CCollection
	var loadFields *C.int64_t
	var fieldCount C.int64_t
	if scope != nil {
		schema, info := scope.Collection.Schema(), scope.LoadInfo
		collection = scope.Collection.rawPointer()
		fieldCount = C.int64_t(len(scope.LoadFields))
		if len(scope.LoadFields) > 0 {
			loadFields = (*C.int64_t)(unsafe.Pointer(&scope.LoadFields[0]))
		}
		defer runtime.KeepAlive(scope)

		manifest = packed.LoadManifestFromContext(ctx, info.GetManifestPath())
		converted, err := convertToSegcoreSegmentLoadInfo(info, schema, manifest, packed.ManifestReadReopen)
		if err != nil {
			return nil, err
		}
		converted.FieldHints = scope.FieldHints
		setEstimateColumnGroups(converted, schema, info)
		loadBlob, err = proto.Marshal(converted)
		if err != nil {
			return nil, err
		}
		if len(loadBlob) == 0 {
			return nil, merr.WrapErrServiceInternalMsg("empty load plan metadata")
		}
		loadPtr = (*C.uint8_t)(unsafe.Pointer(&loadBlob[0]))
	}
	defer runtime.KeepAlive(loadBlob)
	defer runtime.KeepAlive(manifest)
	future := cgo.Async(ctx, func() cgo.CFuturePtr {
		return cgo.CFuturePtr(C.AsyncPrepareSegmentLoadPlan(C.CSegmentInterface(segment.RawPointer()), loadPtr, C.int64_t(len(loadBlob)), manifest.Native(), collection, loadFields, fieldCount))
	}, cgo.WithName("prepare-segment-load-plan"))
	defer future.Release()
	// TODO: Ensure progress in both directions on the shared executor. Running loads can block
	// preparation, and sustained HIGH preparations can starve queued NORMAL executions.
	ptr, err := future.BlockAndLeakyGet()
	if err != nil {
		return nil, err
	}
	plan := &SegmentLoadPlan{handle: C.CSegmentLoadPlan(ptr)}
	options := loadresource.DefaultSegmentLoadingEstimateOptions()
	plan.DeltaDataExpansionFactor = options.DeltaDataExpansionFactor
	// Snapshot before estimating so a concurrent limit change invalidates the result.
	generation := initcore.LoadScratchGeneration()
	var estimate C.CSegmentLoadEstimate
	status := C.EstimatePreparedSegmentLoad(plan.handle, C.CSegmentLoadEstimateOptions{
		external_raw_data_factor:  C.double(options.ExternalRawDataFactor),
		string_json_memory_factor: C.double(options.StringJSONMemoryFactor),
		text_index_expansion:      C.double(options.TextIndexExpansionFactor),
		json_stats_expansion:      C.double(options.JSONKeyStatsExpansionFactor),
	}, &estimate)
	if err := ConsumeCStatusIntoError(&status); err != nil {
		plan.Close()
		return nil, err
	}
	plan.AddedUsage = nativeLoadResource(estimate.profile.added_usage)
	plan.HasIndexLoads = bool(estimate.has_index_loads)
	if !options.TieredEvictionEnabled {
		plan.SharedOverhead = nativeLoadResource(estimate.profile.shared_overhead)
		if estimate.profile.private_overhead.memory_bytes != 0 {
			plan.scratchGeneration = generation
		}
	} else if estimate.mmap_field_count != 0 && estimate.non_evictable.memory_bytes != 0 {
		// Eager mmap defaults still need a writer buffer under tiered eviction.
		plan.scratchGeneration = generation
	}
	plan.NativeLoading = loadresource.PreparedNativeLoadingResource(
		plan.AddedUsage, nativeLoadResource(estimate.profile.private_overhead),
		uint64(estimate.timestamp_memory_bytes), uint64(estimate.interim_index_bytes),
		nativeLoadResource(estimate.non_evictable), int(estimate.mmap_field_count), options)
	return plan, nil
}

func nativeLoadResource(usage C.CLoadResourceUsage) loadresource.LoadResource {
	return loadresource.LoadResource{MemorySize: uint64(usage.memory_bytes), DiskSize: uint64(usage.disk_bytes)}
}

// Execute returns a retriable error if another update invalidated this plan.
// Waiting for the future joins native work before the caller releases its reservation.
func (p *SegmentLoadPlan) Execute(ctx context.Context) error {
	if p.handle == nil {
		return merr.WrapErrServiceInternalMsg("load plan is closed")
	}
	future := cgo.Async(ctx, func() cgo.CFuturePtr {
		return cgo.CFuturePtr(C.AsyncExecuteSegmentLoadPlan(p.handle))
	}, cgo.WithName("execute-segment-load-plan"))
	defer future.Release()
	result, err := future.BlockAndLeakyGet()
	if err != nil {
		return err
	}
	defer C.ReleaseSegmentLoadPlanResult(result)
	if !bool(*(*C.bool)(result)) {
		return merr.WrapErrServiceNotReadyMsg("segment load plan became stale; prepare and reserve again")
	}
	return nil
}

// Close releases metadata only, after execution has stopped. It never drops
// resources already published by the segment.
func (p *SegmentLoadPlan) Close() {
	if p.handle != nil {
		C.ReleaseSegmentLoadPlan(p.handle)
		p.handle = nil
	}
}
