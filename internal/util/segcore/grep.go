// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package segcore

/*
#cgo pkg-config: milvus_core
#include "common/arrow_c_data_c.h"
#include "grep/segment_grep_c.h"
*/
import "C"

import (
	"context"
	"math"
	"runtime"
	"unsafe"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/cdata"

	"github.com/milvus-io/milvus/internal/util/function/chain/types"
	"github.com/milvus-io/milvus/internal/util/function/grep/native"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// NewGrepSegment borrows a segcore segment without taking ownership. The query
// task must keep it pinned until ScanGrep returns. No matcher survives a call.
func NewGrepSegment(segment CSegment) native.Segment {
	return &grepSegment{segment: segment}
}

type grepSegment struct{ segment CSegment }

func (s *grepSegment) ScanGrep(ctx context.Context, input arrow.Record, req native.ScanRequest) (*native.ScanResult, error) {
	if ctx == nil || s == nil || s.segment == nil || s.segment.RawPointer() == nil || input == nil {
		return nil, merr.WrapErrServiceInternalMsg("grep requires context, segment and input record")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c, e := req.CompileLimits, req.ExecutionLimits
	if req.Limit <= 0 || c.MaxRegexBytes == 0 || c.MaxDFACacheBytes == 0 ||
		e.BatchSize <= 0 || e.MaxScanRows < 0 || e.MaxResultBytes == 0 {
		return nil, merr.WrapErrServiceInternalMsg("invalid prepared grep budgets, limit or offsets")
	}
	indices := input.Schema().FieldIndices(types.SegOffsetFieldName)
	if len(indices) != 1 {
		return nil, merr.WrapErrServiceInternalMsg("grep input requires one %s column", types.SegOffsetFieldName)
	}
	offsets, ok := input.Column(indices[0]).(*array.Int64)
	if !ok {
		return nil, merr.WrapErrServiceInternalMsg("grep offsets must be non-null Int64")
	}
	if offsets.NullN() != 0 {
		return nil, merr.WrapErrServiceInternalMsg("grep offsets must be non-null Int64")
	}
	patternCount := req.Spec.PatternCount()
	if patternCount == 0 || uint64(patternCount) > math.MaxUint32 {
		return nil, merr.WrapErrServiceInternalMsg("invalid prepared grep pattern count")
	}
	var blob []byte
	lengths := make([]C.uint64_t, patternCount)
	for i := 0; i < patternCount; i++ {
		pattern := req.Spec.Pattern(i)
		blob = append(blob, pattern...)
		lengths[i] = C.uint64_t(len(pattern))
	}
	options := C.CGrepScanOptions{
		result_mode: C.uint32_t(req.Spec.ResultMode()),
		field_id:    C.int64_t(req.FieldID), limit: C.int64_t(req.Limit), batch_size: C.int64_t(e.BatchSize),
		pattern_kind: C.uint32_t(req.Spec.PatternKind()), case_mode: C.uint32_t(req.Spec.CaseMode()), boundary: C.uint32_t(req.Spec.Boundary()),
		max_regex_bytes: C.uint64_t(c.MaxRegexBytes), max_dfa_cache_bytes: C.uint64_t(c.MaxDFACacheBytes),
		max_result_bytes: C.uint64_t(e.MaxResultBytes),
		max_columns:      C.uint64_t(req.Spec.MaxColumns()),
		max_scan_rows:    C.int64_t(e.MaxScanRows),
		before_context:   C.uint64_t(req.Spec.BeforeContext()), after_context: C.uint64_t(req.Spec.AfterContext()),
	}
	if req.Spec.OnlyMatching() {
		options.only_matching = 1
	}
	if req.UseInvertedIndex {
		options.use_inverted_index = 1
	}
	if count, present := req.Spec.MaxCount(); present {
		options.has_max_count = 1
		options.max_count = C.uint64_t(count)
	}
	var patterns *C.uint8_t
	// The request contains Go pointers, so pin all backing buffers throughout
	// the synchronous native call. No native handle retains the request.
	var pins runtime.Pinner
	defer pins.Unpin()
	pins.Pin(&lengths[0])
	if len(blob) > 0 {
		pins.Pin(&blob[0])
		patterns = (*C.uint8_t)(unsafe.Pointer(&blob[0]))
	}
	request := C.CGrepScanRequest{
		options: options, patterns: patterns, pattern_bytes: C.uint64_t(len(blob)),
		lengths: &lengths[0], pattern_count: C.uint32_t(patternCount),
	}
	jsonPointerBytes := []byte(req.JSONPointer)
	if len(jsonPointerBytes) > 0 {
		pins.Pin(&jsonPointerBytes[0])
		request.json_pointer = (*C.uint8_t)(unsafe.Pointer(&jsonPointerBytes[0]))
		request.json_pointer_bytes = C.uint64_t(len(jsonPointerBytes))
	}
	var inputSchema C.struct_ArrowSchema
	var inputArray C.struct_ArrowArray
	cdata.ExportArrowRecordBatch(input,
		(*cdata.CArrowArray)(unsafe.Pointer(&inputArray)),
		(*cdata.CArrowSchema)(unsafe.Pointer(&inputSchema)))
	defer C.MilvusGoArrowSchemaRelease(&inputSchema)
	defer C.MilvusGoArrowArrayRelease(&inputArray)
	var schema C.struct_ArrowSchema
	var data C.struct_ArrowArray
	defer C.MilvusGoArrowSchemaRelease(&schema)
	defer C.MilvusGoArrowArrayRelease(&data)
	guard := NewCancellationGuard(ctx)
	defer guard.Close()
	status := C.ScanGrep(unsafe.Pointer(s.segment.RawPointer()), &inputSchema, &inputArray,
		&request, &schema, &data, guard.Source())
	runtime.KeepAlive(s.segment)
	runtime.KeepAlive(input)
	runtime.KeepAlive(blob)
	runtime.KeepAlive(lengths)
	runtime.KeepAlive(jsonPointerBytes)
	err := ConsumeCStatusIntoError(&status)
	if err != nil {
		return nil, merr.Wrap(err, "scan grep segment")
	}
	importedSchema, err := cdata.ImportCArrowSchema((*cdata.CArrowSchema)(unsafe.Pointer(&schema)))
	if err != nil {
		return nil, merr.WrapErrServiceInternalErr(err, "import grep result schema")
	}
	record, err := cdata.ImportCRecordBatchWithSchema((*cdata.CArrowArray)(unsafe.Pointer(&data)), importedSchema)
	if err != nil {
		return nil, merr.WrapErrServiceInternalErr(err, "import grep result")
	}
	defer record.Release()
	result, err := newGrepScanResult(record, offsets.Len(), req.Limit)
	if err != nil {
		return nil, err
	}
	return result, nil
}
