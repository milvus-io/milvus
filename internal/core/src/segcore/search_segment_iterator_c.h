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

#pragma once

#ifdef __cplusplus
extern "C" {
#endif

#include <stdbool.h>
#include <stdint.h>

#include "common/type_c.h"
#include "futures/future_c.h"
#include "segcore/plan_c.h"
#include "segcore/segment_c.h"

typedef void* CSearchSegmentIterator;

typedef struct CSearchSegmentIteratorChunk {
    CProto proto;  // Serialized milvus.proto.schema.SearchResultData when !eof.
    int64_t scanned_remote_bytes;
    int64_t scanned_total_bytes;
    int64_t pulled_count;  // Number of valid hits returned by progressive vector_search in this pull.
    int64_t total_data_cnt;
    bool used_interim_index;
    bool is_first_chunk;
    bool eof;
} CSearchSegmentIteratorChunk;

// Asynchronously opens a sealed plain ANN search iterator on one segment,
// backed by progressive plain vector_search pulls starting at batch_size and
// scaling by scale_factor up to full_topk (supporting nq >= 1). Caller must
// keep c_segment alive (via segment handle / ReadState) until
// DeleteSearchSegmentIterator completes. c_plan and c_placeholder_group are
// copied/cloned during open and may be deleted once this future finishes.
// Fails with ErrorCode::Unsupported when the segment or plan shape is not
// eligible (e.g., growing, group-by, range, iterator v2, element-level,
// sparse, or vector array).
CFuture*  // Future<CSearchSegmentIterator>
AsyncOpenSearchSegmentIterator(CTraceContext c_trace,
                               CSegmentInterface c_segment,
                               CSearchPlan c_plan,
                               CPlaceholderGroup c_placeholder_group,
                               uint64_t timestamp,
                               int32_t consistency_level,
                               uint64_t collection_ttl,
                               uint64_t entity_ttl_physical_time_us,
                               bool enable_expr_cache,
                               int64_t full_topk,
                               int64_t batch_size,
                               double scale_factor);

// Asynchronously pulls up to batch_size (passed at open) ordered hits for the
// current query from the segment iterator, acquiring a SegmentReadLease only
// for the duration of this pull. Calls must be serialized by the caller.
// Queries with index < min_query_index are skipped without triggering
// follow-up vector_search pulls (pass 0 when not skipping). Returns a chunk
// with eof=true once all queries are drained. Free the returned pointer with
// DeleteSearchSegmentIteratorChunk.
CFuture*  // Future<CSearchSegmentIteratorChunk>
AsyncNextSearchSegmentIterator(CTraceContext c_trace,
                               CSearchSegmentIterator c_iter,
                               int64_t min_query_index);

void
DeleteSearchSegmentIteratorChunk(CSearchSegmentIteratorChunk* chunk);

// Destroys the native iterator and its owned inputs in reverse dependency
// order. Caller must wait for any in-flight open/next future to complete first.
void
DeleteSearchSegmentIterator(CSearchSegmentIterator c_iter);

#ifdef __cplusplus
}
#endif
