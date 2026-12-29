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
#include <stdbool.h>
#include <stdint.h>
#include "common/common_type_c.h"

#ifdef __cplusplus
extern "C" {
#endif

// WARNING: do not change the enum value of Growing and Sealed
enum SegmentType {
    Invalid = 0,
    Growing = 1,
    Sealed = 2,
    Indexing = 3,
};

typedef enum SegmentType SegmentType;
// pure C don't support that we use schemapb.DataType directly.
// Note: the value of all enumerations must match the corresponding schemapb.DataType.
// TODO: what if there are increments in schemapb.DataType.
enum CDataType {
    None = 0,
    Bool = 1,
    Int8 = 2,
    Int16 = 3,
    Int32 = 4,
    Int64 = 5,

    Float = 10,
    Double = 11,

    String = 20,
    VarChar = 21,

    BinaryVector = 100,
    FloatVector = 101,
    Float16Vector = 102,
    BFloat16Vector = 103,
    SparseFloatVector = 104,
    Int8Vector = 105,
    VectorArray = 106,
};
typedef enum CDataType CDataType;

typedef void* CSegmentInterface;

typedef struct CFieldLogicalSize {
    uint64_t payload_bytes;
    uint64_t validity_bits;
} CFieldLogicalSize;

typedef struct CProto {
    const void* proto_blob;
    int64_t proto_size;
} CProto;

typedef struct CLoadDeletedRecordInfo {
    void* timestamps;
    const uint8_t* primary_keys;
    const uint64_t primary_keys_size;
    int64_t row_count;
} CLoadDeletedRecordInfo;

typedef struct CStorageConfig {
    const char* address;
    const char* bucket_name;
    const char* access_key_id;
    const char* access_key_value;
    const char* root_path;
    const char* storage_type;
    const char* cloud_provider;
    const char* iam_endpoint;
    const char* log_level;
    const char* region;
    bool useSSL;
    const char* sslCACert;
    bool useIAM;
    bool useVirtualHost;
    int64_t requestTimeoutMs;
    const char* gcp_credential_json;
    bool use_custom_part_upload;
    uint32_t max_connections;
    const char* tls_min_version;
    bool use_crc32c_checksum;
    uint32_t talon_mode;
    uint32_t talon_small_read_threshold;
    const char* talon_coordinator;
    uint32_t talon_block_size;
    uint32_t talon_max_idle_per_addr;
    bool talon_enable_for_external_table;
    uint32_t crt_queue_sizes;
    // Milvus-only stage mask; zero from older initializers means all stages.
    uint32_t talon_enabled_stages;
    const char* talon_namespace;
} CStorageConfig;

typedef struct CDiskWriteRateLimiterConfig {
    int64_t refill_period_us;
    int64_t avg_bps;
    int64_t max_burst_bps;
    int32_t high_priority_ratio;
    int32_t middle_priority_ratio;
    int32_t low_priority_ratio;
} CDiskWriteRateLimiterConfig;

typedef struct CDiskWriteConfig {
    const char* mode;
    uint64_t buffer_size_kb;
    int nr_threads;
    CDiskWriteRateLimiterConfig rate_limiter_config;
    // Null retains the pool default for existing C++ aggregate initializers.
    const char* backend;
    // Zero-initialized callers get IDLE for LOW io_uring writes.
    bool disable_io_uring_low_priority_idle;
    // Zero retains the default of 64 outstanding requests.
    uint64_t io_uring_max_inflight;
} CDiskWriteConfig;

typedef struct CArrowReaderConfig {
    int64_t hole_size_limit_bytes;
    int64_t range_size_limit_bytes;
} CArrowReaderConfig;

typedef struct CMmapConfig {
    const char* cache_read_ahead_policy;
    const char* mmap_path;
    uint64_t disk_limit;
    uint64_t fix_file_size;
    bool growing_enable_mmap;
    bool scalar_index_enable_mmap;
    bool scalar_field_enable_mmap;
    bool vector_index_enable_mmap;
    bool vector_field_enable_mmap;
    bool mmap_populate;
    bool mmap_writeback;
    bool json_stats_enable_mmap;
    const char* json_stats_mmap_path;
} CMmapConfig;

typedef struct CTraceConfig {
    const char* exporter;
    float sampleFraction;
    const char* jaegerURL;
    const char* otlpEndpoint;
    const char* otlpMethod;
    const char* otlpHeaders;
    bool oltpSecure;

    int nodeID;
} CTraceConfig;

typedef struct CTraceContext {
    const uint8_t* traceID;
    const uint8_t* spanID;
    uint8_t traceFlags;
} CTraceContext;

typedef struct CNewSegmentResult {
    CStatus status;
    CSegmentInterface segmentPtr;
} CNewSegmentResult;

typedef struct CPluginContext {
    int64_t ez_id;
    int64_t collection_id;
    const char* key;
} CPluginContext;

typedef struct CResourceUsage {
    int64_t memory_bytes;
    int64_t disk_bytes;
} CResourceUsage;

#ifdef __cplusplus
}

#endif
