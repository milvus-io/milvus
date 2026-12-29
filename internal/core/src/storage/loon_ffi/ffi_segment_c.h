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

#include "arrow/c/abi.h"
#include "common/common_type_c.h"
#include "common/type_c.h"
#include "milvus-storage/ffi_c.h"

typedef void* CFFISegmentReader;
typedef void* CFFISegmentWriter;

// Opens a SegmentReader with an optional per-instance CPluginContext.
// c_plugin_context (and its key string) is copied during this call and does
// not need to outlive OpenFFISegmentReader.
LoonFFIResult
OpenFFISegmentReader(const char* segment_path,
                     int64_t version,
                     int64_t manifest_size,
                     struct ArrowSchema* schema_raw,
                     const char** needed_columns,
                     int64_t num_columns,
                     const LoonSegmentReaderConfig* config,
                     const LoonProperties* properties,
                     const CPluginContext* c_plugin_context,
                     CFFISegmentReader* out_handle);

LoonFFIResult
GetFFISegmentReaderSchema(CFFISegmentReader handle,
                          struct ArrowSchema* out_schema);

LoonFFIResult
ReadNextFFISegmentReader(CFFISegmentReader handle,
                         struct ArrowArray* out_array,
                         bool* out_eof);

void
CloseFFISegmentReader(CFFISegmentReader handle);

// Creates a SegmentWriter with an optional per-instance CPluginContext for
// decrypting historical LOBs in rewrite_mode. c_plugin_context is copied
// during this call and does not need to outlive it.
LoonFFIResult
NewFFISegmentWriterWithPluginContext(struct ArrowSchema* schema_raw,
                                     const LoonSegmentWriterConfig* config,
                                     const LoonProperties* properties,
                                     const CPluginContext* c_plugin_context,
                                     CFFISegmentWriter* out_handle);

LoonFFIResult
WriteFFISegmentWriter(CFFISegmentWriter handle, struct ArrowArray* array);

LoonFFIResult
FlushFFISegmentWriter(CFFISegmentWriter handle);

// Closes the SegmentWriter and populates out_output.
// out_output->text_summaries borrows writer-owned storage and remains valid
// only until DestroyFFISegmentWriter(handle) is called.
LoonFFIResult
CloseFFISegmentWriter(CFFISegmentWriter handle,
                      LoonSegmentWriteOutput* out_output);

void
DestroyFFISegmentWriter(CFFISegmentWriter handle);

#ifdef __cplusplus
}
#endif
