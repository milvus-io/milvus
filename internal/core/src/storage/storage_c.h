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

#include "common/common_type_c.h"
#include "common/type_c.h"

// Exactly one buffer is borrowed per stream, for the duration of WriteVoeFile.
typedef struct CVoeStream {
    int64_t field_id;
    size_t depth;
    int64_t begin;
    int64_t bit_count;
    const uint8_t* bitmap;
    size_t bitmap_bytes;
    const int64_t* offsets;
    size_t num_offsets;
} CVoeStream;

CStatus
WriteVoeFile(CStorageConfig config,
             const char* path,
             const CPluginContext* plugin,
             size_t num_streams,
             const CVoeStream* streams);

CStatus
GetLocalUsedSize(const char* c_path, int64_t* size);

CStatus
InitLocalChunkManagerSingleton(const char* path);

CStatus
InitRemoteChunkManagerSingleton(CStorageConfig c_storage_config);

CStatus
InitS3CrtQueueSizes(uint32_t crt_queue_sizes);

uint32_t
GetS3CrtQueueSizes();

CStatus
InitAzureForceFlatNamespace(bool enabled);

void
SetMmapWriteback(bool enabled);

CStatus
InitMmapManager(CMmapConfig c_mmap_config);

void
CleanRemoteChunkManagerSingleton();

void
ResizeTheadPool(int64_t priority, float ratio);

CStatus
InitDiskFileWriterConfig(CDiskWriteConfig c_disk_write_config);

// Configure process-wide Arrow CPU/IO pools and the shared storage Tokio
// runtime. The caller must invoke this once before the first Rust bridge use.
CStatus
InitStorageRuntime(int cpu_threads, int io_threads);

CStatus
InitArrowReaderConfig(CArrowReaderConfig c_arrow_reader_config);

CStatus
InitParquetReaderBackend(const char* reader, const char* external_reader);

const char*
GetParquetReaderBackend(bool external);

void
SetExternalVectorPartialNullAsRowNull(bool enabled);

bool
GetExternalVectorPartialNullAsRowNull();

bool
SetExternalSparseConversionMemoryLimit(int64_t bytes);

int64_t
GetExternalSparseConversionMemoryLimit();

CStatus
InitLoonReaderThreadPool(int32_t num_threads);

// Returns the effective loon reader thread pool size: the number of threads
// actually in use, which is 1 (no pool) until one is created. Needed because
// the pool cannot be destroyed at runtime, so a requested size of 0 after
// creation is a no-op and callers must report what is really in effect.
int32_t
GetLoonReaderThreadPoolSize();

CStatus
InitExternalIopsConfig(uint32_t initial_rate, uint32_t max_rate);

CStatus
InitCredentialBrokerPolicy(const char* endpoints_json);

CStatus
InitExternalServerIdentityPolicy(bool allowed);

// Plugin related APIs
CStatus
InitPluginLoader(const char* plugin_path);

void
CleanPluginLoader();

CStatus
PutOrRefPluginContext(CPluginContext c_plugin_context);

CStatus
UnRefPluginContext(CPluginContext c_plugin_context);

#ifdef __cplusplus
};
#endif
