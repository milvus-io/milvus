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

#include "segcore/plan_c.h"
#include "segcore/search_result_export_c.h"
*/
import "C"

import (
	"context"
	"runtime"
	"unsafe"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// FastReduceResult stores each query's winners consecutively, in request order.
type FastReduceResult struct {
	AllSearchCount   int64
	StorageCost      StorageCost
	ScanFeatureBits  uint64
	IsStringPK       bool
	ElementLevel     bool
	HasTargetEntries bool
	Topks            []int64
	Scores           []float32
	Int64IDs         []int64
	StrIDs           []string
	ElementIndices   []int64
	SegIndices       []int32
	SegOffsets       []int64
}

func ReduceSearchResultsFast(ctx context.Context, plan *SearchPlan, placeholderGroup unsafe.Pointer, results []*SearchResult, sliceNQs, sliceTopKs []int64) (*FastReduceResult, error) {
	cResults, err := reduceInputs(ctx, plan, placeholderGroup, results, sliceNQs, sliceTopKs)
	if err != nil {
		return nil, err
	}
	trace := ParseCTraceContext(ctx)
	defer runtime.KeepAlive(trace)
	guard := NewCancellationGuard(ctx)
	defer guard.Close()
	var out C.CFastReduceResult
	defer C.FreeFastReduceResult(&out)
	status := C.ReduceSearchResultsFast(
		trace.ctx, plan.cSearchPlan, C.CPlaceholderGroup(placeholderGroup),
		&cResults[0], C.int64_t(len(results)),
		(*C.int64_t)(unsafe.Pointer(&sliceNQs[0])), C.int64_t(len(sliceNQs)),
		(*C.int64_t)(unsafe.Pointer(&sliceTopKs[0])), &out, guard.Source(),
	)
	runtime.KeepAlive(cResults)
	runtime.KeepAlive(sliceNQs)
	runtime.KeepAlive(sliceTopKs)
	runtime.KeepAlive(results)
	runtime.KeepAlive(plan)
	// Preserve the score validation contract of the Go heap merge.
	nonFinite := status.error_code != 0 && C.GoString(status.error_msg) == C.MILVUS_FAST_REDUCE_NONFINITE
	if err := ConsumeCStatusIntoError(&status); err != nil {
		if nonFinite {
			return nil, merr.WrapErrFunctionFailed(err, "invalid reduce score")
		}
		return nil, err
	}
	return copyFastResult(&out), nil
}

func copyFastResult(out *C.CFastReduceResult) *FastReduceResult {
	rows := int(out.total_rows)
	r := &FastReduceResult{
		AllSearchCount: int64(out.all_search_count),
		StorageCost: StorageCost{
			ScannedRemoteBytes: int64(out.scanned_remote_bytes),
			ScannedTotalBytes:  int64(out.scanned_total_bytes),
		},
		ScanFeatureBits:  uint64(out.scan_feature_bits),
		IsStringPK:       bool(out.is_string_pk),
		ElementLevel:     bool(out.element_level),
		HasTargetEntries: bool(out.has_target_entries),
		Topks:            append([]int64(nil), unsafe.Slice((*int64)(unsafe.Pointer(out.topks)), int(out.total_nq))...),
		Scores:           append([]float32(nil), unsafe.Slice((*float32)(unsafe.Pointer(out.scores)), rows)...),
	}
	if r.IsStringPK {
		packed := string(unsafe.Slice((*byte)(unsafe.Pointer(out.str_id_data)), int(out.str_id_data_len)))
		offsets := unsafe.Slice((*int64)(unsafe.Pointer(out.str_id_offsets)), rows+1)
		r.StrIDs = make([]string, rows)
		for i := range r.StrIDs {
			r.StrIDs[i] = packed[offsets[i]:offsets[i+1]]
		}
	} else {
		r.Int64IDs = append([]int64(nil), unsafe.Slice((*int64)(unsafe.Pointer(out.int64_ids)), rows)...)
	}
	if r.ElementLevel {
		r.ElementIndices = append([]int64(nil), unsafe.Slice((*int64)(unsafe.Pointer(out.element_indices)), rows)...)
	}
	if r.HasTargetEntries {
		r.SegIndices = append([]int32(nil), unsafe.Slice((*int32)(unsafe.Pointer(out.seg_indices)), rows)...)
		r.SegOffsets = append([]int64(nil), unsafe.Slice((*int64)(unsafe.Pointer(out.seg_offsets)), rows)...)
	}
	return r
}
