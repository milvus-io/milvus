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

#include <stdlib.h>
#include <stdint.h>
#include "common/arrow_c_data_c.h"
#include "common/type_c.h"
#include "segcore/retrieve_result_export_c.h"
*/
import "C"

import (
	"context"
	"runtime"
	"unsafe"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/cdata"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// CheckRetrieveFieldBudget checks the original per-RPC estimate against a
// single limit before independent workers start reading their winning offsets.
func CheckRetrieveFieldBudget(plan *RetrievePlan, segments []CSegment, counts []int64, limit int64) error {
	if len(segments) == 0 || len(counts) != len(segments) || plan == nil || plan.cRetrievePlan == nil || limit < 0 {
		return merr.WrapErrServiceInternalMsg("unaligned retrieve budget inputs")
	}
	native := make([]C.CSegmentInterface, len(segments))
	for i, segment := range segments {
		if segment == nil || counts[i] < 0 {
			return merr.WrapErrServiceInternalMsg("invalid retrieve budget segment at index %d", i)
		}
		native[i] = C.CSegmentInterface(segment.RawPointer())
	}
	status := C.CheckRetrieveFieldBudget(&native[0], (*C.int64_t)(unsafe.Pointer(&counts[0])), C.int64_t(len(native)), plan.cRetrievePlan, C.int64_t(limit))
	runtime.KeepAlive(segments)
	runtime.KeepAlive(plan)
	return ConsumeCStatusIntoError(&status)
}

// FillRetrieveFieldsOrdered reads output fields from multiple segments
// and returns one Arrow RecordBatch in the specified row order.
// Field averages are checked against maxOutputSize before reading any fields.
// The caller is responsible for releasing the returned record.
func FillRetrieveFieldsOrdered(
	ctx context.Context,
	segments []CSegment,
	plan *RetrievePlan,
	segIndices []int32,
	segOffsets []int64,
	maxOutputSize int64,
) (arrow.Record, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if maxOutputSize < 0 {
		return nil, merr.WrapErrServiceInternalMsg("negative retrieve output budget")
	}
	if plan == nil || plan.cRetrievePlan == nil {
		return nil, merr.WrapErrParameterInvalidMsg("nil retrieve plan")
	}
	if len(segments) == 0 {
		return nil, merr.WrapErrParameterInvalidMsg("empty segments")
	}
	if len(segIndices) != len(segOffsets) {
		return nil, merr.WrapErrParameterInvalidMsg(
			"unaligned segment indices (%d) and offsets (%d)",
			len(segIndices), len(segOffsets))
	}

	cSegments := make([]C.CSegmentInterface, len(segments))
	for i, seg := range segments {
		if seg == nil {
			return nil, merr.WrapErrParameterInvalidMsg("nil segment at index %d", i)
		}
		cSegments[i] = C.CSegmentInterface(seg.RawPointer())
	}

	var segIndicesPtr *C.int32_t
	var segOffsetsPtr *C.int64_t
	if len(segIndices) > 0 {
		segIndicesPtr = (*C.int32_t)(unsafe.Pointer(&segIndices[0]))
		segOffsetsPtr = (*C.int64_t)(unsafe.Pointer(&segOffsets[0]))
	}

	var cSchema C.struct_ArrowSchema
	var cArray C.struct_ArrowArray
	guard := NewCancellationGuard(ctx)
	defer guard.Close()
	status := C.FillRetrieveFieldsOrdered(
		&cSegments[0],
		C.int64_t(len(cSegments)),
		plan.cRetrievePlan,
		C.uint64_t(plan.Timestamp),
		segIndicesPtr,
		segOffsetsPtr,
		C.int64_t(len(segIndices)),
		C.int64_t(maxOutputSize),
		&cSchema,
		&cArray,
		guard.Source(),
	)
	runtime.KeepAlive(segIndices)
	runtime.KeepAlive(segOffsets)
	runtime.KeepAlive(cSegments)
	runtime.KeepAlive(segments)
	runtime.KeepAlive(plan)
	if err := ConsumeCStatusIntoError(&status); err != nil {
		C.MilvusGoArrowSchemaRelease(&cSchema)
		C.MilvusGoArrowArrayRelease(&cArray)
		return nil, err
	}

	schema, err := cdata.ImportCArrowSchema(
		(*cdata.CArrowSchema)(unsafe.Pointer(&cSchema)))
	C.MilvusGoArrowSchemaRelease(&cSchema)
	if err != nil {
		C.MilvusGoArrowArrayRelease(&cArray)
		return nil, merr.WrapErrServiceInternal(
			"failed to import Arrow schema", err.Error())
	}
	record, err := cdata.ImportCRecordBatchWithSchema(
		(*cdata.CArrowArray)(unsafe.Pointer(&cArray)), schema)
	if err != nil {
		C.MilvusGoArrowArrayRelease(&cArray)
		return nil, merr.WrapErrServiceInternal(
			"failed to import Arrow RecordBatch", err.Error())
	}
	return record, nil
}
