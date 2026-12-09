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

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/cgo"
	"github.com/milvus-io/milvus/internal/util/schemautil"
	"github.com/milvus-io/milvus/internal/util/segcore/loadresource"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// SegmentLoadPlan owns native planning metadata. The caller must keep the
// segment pinned through Execute and Close; these methods are not concurrent.
type SegmentLoadPlan struct {
	handle C.CSegmentLoadPlan
	// HasIndexLoads includes new and replacement indexes, not retained indexes.
	HasIndexLoads bool
	// NativeCostsReserved captures whether Loading/NativeLoading include the native profile.
	NativeCostsReserved bool
	// NativeAdded and NativeOverhead are unfiltered execution costs. Loading
	// applies Go ancillary costs and the existing tiered reservation policy.
	ResourceEstimate loadresource.LoadResourceEstimate
	NativeAdded      loadresource.SegmentResourceUsage
	NativeOverhead   loadresource.SegmentResourceUsage
	Loading          loadresource.SegmentResourceUsage
	// NativeLoading applies tiered policy without Go ancillary costs.
	NativeLoading loadresource.SegmentResourceUsage
	// Loaded describes the whole target segment, not this plan's new resources.
	Loaded loadresource.SegmentResourceUsage
}

// PrepareSegmentLoadPlan performs cancellable metadata I/O before admission.
// initial selects initial Load rather than Reopen; schemaVersion is the native
// collection schema version associated with schema.
func PrepareSegmentLoadPlan(ctx context.Context, segment CSegment, schema *schemapb.CollectionSchema, schemaVersion uint64, info *querypb.SegmentLoadInfo, initial bool) (*SegmentLoadPlan, error) {
	return prepareSegmentLoadPlan(ctx, segment, schema, schemaVersion, info, initial, nil)
}

// PrepareReadStateLoadPlan captures the same immutable collection scope as Reopen.
// The caller keeps the collection and private segment alive through execution.
func PrepareReadStateLoadPlan(ctx context.Context, segment CSegment, req *ReopenRequest) (*SegmentLoadPlan, error) {
	return prepareSegmentLoadPlan(ctx, segment, req.Collection.Schema(), 0, req.LoadInfo, false, req)
}

func prepareSegmentLoadPlan(ctx context.Context, segment CSegment, schema *schemapb.CollectionSchema, schemaVersion uint64, info *querypb.SegmentLoadInfo, initial bool, scope *ReopenRequest) (*SegmentLoadPlan, error) {
	var loadBlob, schemaBlob []byte
	var loadPtr *C.uint8_t
	var schemaPtr unsafe.Pointer
	var manifest *packed.LoadManifest
	var collection C.CCollection
	var loadFields *C.int64_t
	var fieldCount C.int64_t
	if scope != nil {
		collection = scope.Collection.rawPointer()
		fieldCount = C.int64_t(len(scope.LoadFields))
		if len(scope.LoadFields) > 0 {
			loadFields = (*C.int64_t)(unsafe.Pointer(&scope.LoadFields[0]))
		}
		defer runtime.KeepAlive(scope)
	}
	if !initial {
		if info != nil {
			info.EstimatedBytesPerRow = loadresource.EstimateBytesPerRow(schema, info)
			manifest = packed.LoadManifestFromContext(ctx, info.GetManifestPath())
		}
		converted, err := convertToSegcoreSegmentLoadInfo(info, manifest, packed.ManifestReadReopen)
		if err != nil {
			return nil, err
		}
		if scope != nil {
			converted.FieldHints = scope.FieldHints
		}
		loadBlob, err = proto.Marshal(converted)
		if err != nil {
			return nil, err
		}
		if scope == nil {
			schemaBlob, err = schemautil.MarshalCollectionSchemaForNative(schema)
			if err != nil {
				return nil, err
			}
		}
		if len(loadBlob) == 0 || (scope == nil && len(schemaBlob) == 0) {
			return nil, merr.WrapErrServiceInternalMsg("empty load plan metadata")
		}
		loadPtr = (*C.uint8_t)(unsafe.Pointer(&loadBlob[0]))
		if len(schemaBlob) > 0 {
			schemaPtr = unsafe.Pointer(&schemaBlob[0])
		}
	}
	defer runtime.KeepAlive(loadBlob)
	defer runtime.KeepAlive(schemaBlob)
	defer runtime.KeepAlive(manifest)
	future := cgo.Async(ctx, func() cgo.CFuturePtr {
		return cgo.CFuturePtr(C.AsyncPrepareSegmentLoadPlan(C.CSegmentInterface(segment.RawPointer()), loadPtr, C.int64_t(len(loadBlob)), schemaPtr, C.int64_t(len(schemaBlob)), C.uint64_t(schemaVersion), manifest.Native(), collection, loadFields, fieldCount))
	}, cgo.WithName("prepare-segment-load-plan"))
	defer future.Release()
	ptr, err := future.BlockAndLeakyGet()
	if err != nil {
		return nil, err
	}
	plan := &SegmentLoadPlan{handle: C.CSegmentLoadPlan(ptr)}
	options := loadresource.DefaultSegmentLoadingEstimateOptions()
	request, err := loadresource.MarshalResourceEstimateRequest(ctx, []*schemapb.CollectionSchema{schema}, []*querypb.SegmentLoadInfo{info}, options.MmapVectorField, options.MmapScalarField, options.PreferFieldDataWhenIndexHasRawData, false)
	if err != nil {
		plan.Close()
		return nil, err
	}
	var estimate C.CSegmentLoadEstimate
	status := C.EstimatePreparedSegmentLoad(plan.handle, (*C.uint8_t)(unsafe.Pointer(&request[0])), C.uint64_t(len(request)), &estimate)
	if err := ConsumeCStatusIntoError(&status); err != nil {
		plan.Close()
		return nil, err
	}
	plan.ResourceEstimate = loadresource.LoadResourceEstimate{
		MemoryBase:         uint64(estimate.profile.memory_base),
		DiskBase:           uint64(estimate.profile.disk_base),
		ReadBytes:          uint64(estimate.profile.read_bytes),
		ReadTaskBytes:      uint64(estimate.profile.read_task_bytes),
		OffsetBytes:        uint64(estimate.profile.offset_bytes),
		OffsetTaskBytes:    uint64(estimate.profile.offset_task_bytes),
		SyncWriterTasks:    uint64(estimate.profile.sync_writer_tasks),
		AsyncWriterTasks:   uint64(estimate.profile.async_writer_tasks),
		Workers:            uint64(estimate.profile.workers),
		Budget:             uint64(estimate.profile.budget),
		ChunkWorkers:       uint64(estimate.profile.chunk_workers),
		SyncWorkers:        uint64(estimate.profile.sync_workers),
		AsyncWriterWorkers: uint64(estimate.profile.async_writer_workers),
		WriterBuffer:       uint64(estimate.profile.writer_buffer),
	}
	plan.HasIndexLoads = bool(estimate.has_index_loads)
	plan.NativeCostsReserved = !options.TieredEvictionEnabled
	plan.NativeAdded = loadresource.SegmentResourceUsage{MemoryBytes: uint64(estimate.added_memory_bytes), DiskBytes: uint64(estimate.added_disk_bytes)}
	plan.NativeOverhead = loadresource.SegmentResourceUsage{MemoryBytes: uint64(estimate.overhead_memory_bytes), DiskBytes: uint64(estimate.overhead_disk_bytes)}
	plan.Loading = loadresource.PreparedLoadingResource(schema, info,
		plan.NativeAdded, plan.NativeOverhead,
		uint64(estimate.timestamp_memory_bytes), uint64(estimate.interim_index_bytes), int(estimate.mmap_field_count), options)
	plan.NativeLoading = loadresource.PreparedNativeLoadingResource(plan.NativeAdded, plan.NativeOverhead, uint64(estimate.timestamp_memory_bytes), uint64(estimate.interim_index_bytes), int(estimate.mmap_field_count), options)
	plan.Loaded = loadresource.SegmentResourceUsage{MemoryBytes: uint64(estimate.loaded_memory_bytes), DiskBytes: uint64(estimate.loaded_disk_bytes)}
	return plan, nil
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
