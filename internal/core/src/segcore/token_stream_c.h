// Copyright (C) 2019-2020 Zilliz. All rights reserved.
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

#include <stddef.h>
#include <stdint.h>
#include <stdbool.h>

#include "common/common_type_c.h"

#ifdef __cplusplus
extern "C" {
#endif

typedef void* CTokenStream;
typedef struct CToken {
    const char* token;
    size_t token_len;
    int64_t start_offset;
    int64_t end_offset;
    int64_t position;
    int64_t position_length;
} CToken;

// Caller-owned scratch space. Each end is a byte offset into data.
// If a token does not fit, overflow borrows that final token until the
// next advance or stream destruction. Consume it after the packed tokens.
typedef struct CTokenBatch {
    char data[16 * 1024];
    uint16_t ends[2048];
    size_t count;
    const char* overflow;
    size_t overflow_len;
    bool done;
} CTokenBatch;

CStatus
token_stream_read_batch(CTokenStream stream, CTokenBatch* batch);

void free_token_stream(CTokenStream);

bool token_stream_advance(CTokenStream);

// Token text is borrowed until the stream advances or is freed.
CToken token_stream_get_token_view(CTokenStream);

#ifdef __cplusplus
}
#endif
