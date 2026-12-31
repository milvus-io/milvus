// Copyright (C) 2019-2026 Zilliz. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License

#pragma once
#include <stdint.h>
#include "common/type_c.h"
#ifdef __cplusplus
extern "C" {
#endif
struct ArrowSchema;
struct ArrowArray;
// No pointers: safe to pass from Go for the duration of the synchronous call.
typedef struct {
    uint32_t use_inverted_index;
    int64_t field_id;
    int64_t limit;
    int64_t batch_size;
    // Soft text-row threshold checked between batches; zero disables it.
    int64_t max_scan_rows;
    uint32_t pattern_kind, case_mode, boundary;
    uint32_t has_max_count;
    uint64_t max_regex_bytes, max_dfa_cache_bytes;
    uint64_t max_result_bytes;
    // Per-field matching-line cap, distinct from the Query document limit.
    uint64_t max_count;
    uint64_t before_context, after_context;
    uint32_t result_mode;  // 0: details, 1: count, 2: existence
    // 1 emits per-occurrence details or counts occurrences under result_mode=1.
    uint32_t only_matching;
    // Maximum unescaped bytes per detail item; zero disables omission.
    uint64_t max_columns;
} CGrepScanOptions;
// Borrowed only for ScanGrep. Go callers pin patterns, lengths and
// json_pointer for the duration of the synchronous cgo call.
typedef struct {
    CGrepScanOptions options;
    const uint8_t* patterns;
    uint64_t pattern_bytes;
    const uint64_t* lengths;
    uint32_t pattern_count;
    // Empty selects ordinary VARCHAR/TEXT or the whole JSON document.
    // A nonempty RFC 6901 pointer selects a path on a JSON field only.
    const uint8_t* json_pointer;
    uint64_t json_pointer_bytes;
} CGrepScanRequest;
// Input is a RecordBatch with $seg_offset:Int64; other columns are retained
// for this synchronous call and ignored unless consumed by the operator.
// Import consumes the C descriptors; caller releases any unconsumed descriptors
// on failure. No input buffers are retained after return.
// Patterns are concatenated bytes with one length per pattern. Inputs and
// segment are borrowed through return. Outputs own their Arrow buffers.
// Record columns: positions:Int64 and details:Binary (milvus.data_type=JSON).
// Each Binary row is a UTF-8 JSON object. Summary modes return {"count":N}
// (matching lines, or occurrences when only_matching=1) or {} for existence.
// Details mode returns matching/context items:
// {"items":[{"type":"match","text":"...","line_number":1,"absolute_offset":0,
//   "starts":[...],"ends":[...]}]}. Full and context lines retain original LF;
// only_matching occurrences omit terminal LF. Items exceeding max_columns emit
// empty text and empty starts/ends without UTF-8 validation. Invalid UTF-8 in
// retained detail text returns DataFormatBroken; summary modes skip UTF-8
// validation. Line numbers are one-based; absolute offsets count bytes from
// the start of the original field. Paired starts/ends are byte ranges relative
// to text. Context items have type="context" and empty starts/ends arrays.
// Matching spans are enumerated without terminal LF, including empty EOF matches.
CStatus
ScanGrep(void* segment,
         struct ArrowSchema* input_schema,
         struct ArrowArray* input_array,
         const CGrepScanRequest* request,
         struct ArrowSchema* out_schema,
         struct ArrowArray* out_array,
         void* cancellation_source);
#ifdef __cplusplus
}
#endif
