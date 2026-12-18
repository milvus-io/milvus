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

#include "storage/storage_c.h"

#include <exception>
#include <memory>
#include <string>

#include "PluginInterface.h"
#include "common/CGoCatch.h"
#include "common/EasyAssert.h"
#include "common/init_c.h"
#include "monitor/scope_metric.h"
#include "storage/FileWriter.h"
#include "storage/LocalChunkManager.h"
#include "storage/LocalChunkManagerSingleton.h"
#include "storage/MmapManager.h"
#include "storage/PluginLoader.h"
#include "storage/RemoteChunkManagerSingleton.h"
#include "storage/ThreadPools.h"
#include "storage/KeyRetriever.h"
#include "storage/Types.h"
#include "storage/Util.h"
#include "storage/loon_ffi/property_singleton.h"
#include "storage/loon_ffi/util.h"
#include "milvus-storage/thread_pool.h"

CStatus
GetLocalUsedSize(const char* c_dir, int64_t* size) {
    SCOPE_CGO_CALL_METRIC();

    try {
        auto local_chunk_manager =
            milvus::storage::LocalChunkManagerSingleton::GetInstance()
                .GetChunkManager();
        std::string dir(c_dir);
        if (local_chunk_manager->DirExist(dir)) {
            *size = local_chunk_manager->GetSizeOfDir(dir);
        } else {
            *size = 0;
        }
        return milvus::SuccessCStatus();
    } catch (std::exception& e) {
        return milvus::FailureCStatus(&e);
    }
}

CStatus
InitLocalChunkManagerSingleton(const char* c_path) {
    try {
        std::string path(c_path);
        milvus::storage::LocalChunkManagerSingleton::GetInstance().Init(path);

        return milvus::SuccessCStatus();
    } catch (std::exception& e) {
        return milvus::FailureCStatus(&e);
    }
}

CStatus
InitRemoteChunkManagerSingleton(CStorageConfig c_storage_config) {
    try {
        milvus::storage::StorageConfig storage_config;
        storage_config.address = std::string(c_storage_config.address);
        storage_config.bucket_name = std::string(c_storage_config.bucket_name);
        storage_config.access_key_id =
            std::string(c_storage_config.access_key_id);
        storage_config.access_key_value =
            std::string(c_storage_config.access_key_value);
        storage_config.root_path = std::string(c_storage_config.root_path);
        storage_config.storage_type =
            std::string(c_storage_config.storage_type);
        storage_config.cloud_provider =
            std::string(c_storage_config.cloud_provider);
        storage_config.iam_endpoint =
            std::string(c_storage_config.iam_endpoint);
        storage_config.cloud_provider =
            std::string(c_storage_config.cloud_provider);
        storage_config.log_level = std::string(c_storage_config.log_level);
        storage_config.useSSL = c_storage_config.useSSL;
        storage_config.sslCACert = std::string(c_storage_config.sslCACert);
        storage_config.useIAM = c_storage_config.useIAM;
        storage_config.useVirtualHost = c_storage_config.useVirtualHost;
        storage_config.region = c_storage_config.region;
        storage_config.requestTimeoutMs = c_storage_config.requestTimeoutMs;
        storage_config.max_connections = c_storage_config.max_connections;
        storage_config.gcp_credential_json =
            std::string(c_storage_config.gcp_credential_json);
        if (c_storage_config.tls_min_version != nullptr) {
            storage_config.tls_min_version =
                std::string(c_storage_config.tls_min_version);
        }
        storage_config.use_crc32c_checksum =
            c_storage_config.use_crc32c_checksum;
        storage_config.talon_mode = c_storage_config.talon_mode;
        storage_config.talon_enabled_stages =
            c_storage_config.talon_enabled_stages;
        storage_config.talon_small_read_threshold =
            c_storage_config.talon_small_read_threshold;
        storage_config.talon_coordinator =
            c_storage_config.talon_coordinator != nullptr
                ? c_storage_config.talon_coordinator
                : "";
        storage_config.talon_block_size = c_storage_config.talon_block_size;
        if (c_storage_config.talon_namespace != nullptr) {
            storage_config.talon_namespace = c_storage_config.talon_namespace;
        }
        storage_config.talon_max_idle_per_addr =
            c_storage_config.talon_max_idle_per_addr;
        storage_config.talon_enable_for_external_table =
            c_storage_config.talon_enable_for_external_table;
        milvus::storage::RemoteChunkManagerSingleton::GetInstance().Init(
            storage_config);

        return milvus::SuccessCStatus();
    } catch (std::exception& e) {
        return milvus::FailureCStatus(&e);
    }
}

CStatus
InitS3CrtQueueSizes(uint32_t crt_queue_sizes) {
    try {
        milvus::storage::LoonFFIPropertiesSingleton::GetInstance()
            .SetS3CrtQueueSizes(crt_queue_sizes);
        return milvus::SuccessCStatus();
    } catch (std::exception& e) {
        return milvus::FailureCStatus(&e);
    }
}

CStatus
InitAzureForceFlatNamespace(bool enabled) {
    try {
        milvus::storage::LoonFFIPropertiesSingleton::GetInstance()
            .SetAzureForceFlatNamespace(enabled);
        return milvus::SuccessCStatus();
    } catch (std::exception& e) {
        return milvus::FailureCStatus(&e);
    }
}

CStatus
InitMmapManager(CMmapConfig c_mmap_config) {
    try {
        milvus::storage::MmapConfig mmap_config;
        mmap_config.cache_read_ahead_policy =
            std::string(c_mmap_config.cache_read_ahead_policy);
        mmap_config.mmap_path = std::string(c_mmap_config.mmap_path);
        mmap_config.disk_limit = c_mmap_config.disk_limit;
        mmap_config.fix_file_size = c_mmap_config.fix_file_size;
        mmap_config.growing_enable_mmap = c_mmap_config.growing_enable_mmap;
        mmap_config.scalar_index_enable_mmap =
            c_mmap_config.scalar_index_enable_mmap;
        mmap_config.scalar_field_enable_mmap =
            c_mmap_config.scalar_field_enable_mmap;
        mmap_config.vector_index_enable_mmap =
            c_mmap_config.vector_index_enable_mmap;
        mmap_config.vector_field_enable_mmap =
            c_mmap_config.vector_field_enable_mmap;
        mmap_config.mmap_populate = c_mmap_config.mmap_populate;
        mmap_config.mmap_writeback = c_mmap_config.mmap_writeback;
        mmap_config.json_stats_enable_mmap =
            c_mmap_config.json_stats_enable_mmap;
        mmap_config.json_stats_mmap_path =
            std::string(c_mmap_config.json_stats_mmap_path);
        milvus::storage::MmapManager::GetInstance().Init(mmap_config);
        return milvus::SuccessCStatus();
    } catch (std::exception& e) {
        return milvus::FailureCStatus(&e);
    }
}

CStatus
InitDiskFileWriterConfig(CDiskWriteConfig c_disk_write_config) {
    try {
        std::string mode_str(c_disk_write_config.mode);
        if (mode_str == "direct") {
            milvus::storage::FileWriter::SetMode(
                milvus::storage::FileWriter::WriteMode::DIRECT);
            // buffer size checking is done in FileWriter::SetBufferSize,
            // and it will try to find a proper and valid buffer size
            milvus::storage::FileWriter::SetBufferSize(
                c_disk_write_config.buffer_size_kb * 1024);  // convert to bytes
        } else if (mode_str == "buffered") {
            milvus::storage::FileWriter::SetMode(
                milvus::storage::FileWriter::WriteMode::BUFFERED);
        } else {
            return milvus::FailureCStatus(milvus::ConfigInvalid,
                                          "Invalid mode");
        }
        milvus::storage::FileWriteWorkerPool::GetInstance().Configure(
            c_disk_write_config.nr_threads);
        // configure rate limiter
        milvus::storage::io::WriteRateLimiter::GetInstance().Configure(
            c_disk_write_config.rate_limiter_config.refill_period_us,
            c_disk_write_config.rate_limiter_config.avg_bps,
            c_disk_write_config.rate_limiter_config.max_burst_bps,
            c_disk_write_config.rate_limiter_config.high_priority_ratio,
            c_disk_write_config.rate_limiter_config.middle_priority_ratio,
            c_disk_write_config.rate_limiter_config.low_priority_ratio);
        return milvus::SuccessCStatus();
    } catch (std::exception& e) {
        return milvus::FailureCStatus(&e);
    }
}

CStatus
InitStorageRuntime(const int cpu_threads, const int io_threads) {
    try {
        if (cpu_threads <= 0 || io_threads <= 0) {
            return milvus::FailureCStatus(
                milvus::ConfigInvalid,
                "storage runtime thread counts must be positive");
        }
        const auto status = milvus_storage::ConfigureStorageRuntime(
            static_cast<uint32_t>(cpu_threads),
            static_cast<uint32_t>(io_threads));
        if (!status.ok()) {
            // Storage reports late/duplicate Tokio initialization as Invalid.
            // With validated counts this is a runtime setup failure, not bad input.
            return milvus::FailureCStatus(milvus::UnexpectedError,
                                          status.ToString());
        }
        UpdateArrowIOThreadPoolMetrics();
        return milvus::SuccessCStatus();
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}

CStatus
InitArrowReaderConfig(CArrowReaderConfig c_arrow_reader_config) {
    try {
        if (c_arrow_reader_config.hole_size_limit_bytes < 0) {
            return milvus::FailureCStatus(
                milvus::ConfigInvalid,
                "arrow reader hole size limit must be non-negative");
        }
        if (c_arrow_reader_config.range_size_limit_bytes < 0) {
            return milvus::FailureCStatus(
                milvus::ConfigInvalid,
                "arrow reader range size limit must be non-negative");
        }
        milvus::storage::ConfigureArrowReaderProperties(
            c_arrow_reader_config.hole_size_limit_bytes,
            c_arrow_reader_config.range_size_limit_bytes);
        milvus::storage::LoonFFIPropertiesSingleton::GetInstance()
            .SetArrowReaderConfig(c_arrow_reader_config.hole_size_limit_bytes,
                                  c_arrow_reader_config.range_size_limit_bytes);
        return milvus::SuccessCStatus();
    } catch (std::exception& e) {
        return milvus::FailureCStatus(&e);
    }
}

void
SetExternalVectorPartialNullAsRowNull(bool enabled) {
    milvus::storage::SetExternalVectorPartialNullAsRowNull(enabled);
}

bool
GetExternalVectorPartialNullAsRowNull() {
    return milvus::storage::GetExternalVectorPartialNullAsRowNull();
}

bool
SetExternalSparseConversionMemoryLimit(int64_t bytes) {
    return milvus::storage::SetExternalSparseConversionMemoryLimit(bytes);
}

int64_t
GetExternalSparseConversionMemoryLimit() {
    return milvus::storage::GetExternalSparseConversionMemoryLimit();
}

CStatus
InitLoonReaderThreadPool(int32_t num_threads) {
    try {
        if (num_threads < 0) {
            return milvus::FailureCStatus(
                milvus::ConfigInvalid,
                "loon reader thread pool size must be non-negative");
        }
        // 0 = leave the pool uninitialized (loon reads stay sequential,
        // the pre-existing behavior). Non-zero values resize an existing
        // pool in either direction, but 0 cannot destroy it, so a rollback
        // to 0 is a no-op — callers must surface
        // GetLoonReaderThreadPoolSize() rather than the requested value,
        // otherwise the rollback looks applied while the old pool is still
        // serving reads.
        if (num_threads == 0) {
            return milvus::SuccessCStatus();
        }
        milvus_storage::ThreadPoolHolder::WithSingleton(num_threads);
        return milvus::SuccessCStatus();
    } catch (std::exception& e) {
        return milvus::FailureCStatus(&e);
    }
}

int32_t
GetLoonReaderThreadPoolSize() {
    return static_cast<int32_t>(
        milvus_storage::ThreadPoolHolder::GetParallelism());
}

CStatus
InitIndexBuildReadWindow(int64_t window_bytes) {
    try {
        if (window_bytes < 0) {
            return milvus::FailureCStatus(
                milvus::ConfigInvalid,
                "index build read window must be non-negative");
        }
        // milvus-storage validates reader.record_batch_max_size in
        // [1, 4GB]; reject out-of-range here so a bad config fails at
        // init/update time instead of at the first build task.
        constexpr int64_t kMaxWindowBytes = 4LL * 1024 * 1024 * 1024;
        if (window_bytes > kMaxWindowBytes) {
            return milvus::FailureCStatus(
                milvus::ConfigInvalid,
                "index build read window must not exceed 4GB");
        }
        milvus::storage::LoonFFIPropertiesSingleton::GetInstance()
            .SetIndexBuildReadWindow(window_bytes);
        return milvus::SuccessCStatus();
    } catch (std::exception& e) {
        return milvus::FailureCStatus(&e);
    }
}

CStatus
InitExternalIopsConfig(uint32_t initial_rate, uint32_t max_rate) {
    try {
        if (initial_rate == 0) {
            return milvus::FailureCStatus(
                milvus::ConfigInvalid,
                "external IOPS initial rate must be greater than zero");
        }
        milvus::storage::LoonFFIPropertiesSingleton::GetInstance()
            .SetExternalIopsConfig(initial_rate, max_rate);
        return milvus::SuccessCStatus();
    } catch (std::exception& e) {
        return milvus::FailureCStatus(&e);
    }
}

void
CleanRemoteChunkManagerSingleton() {
    milvus::storage::RemoteChunkManagerSingleton::GetInstance().Release();
}

void
ResizeTheadPool(int64_t priority, float ratio) {
    milvus::ThreadPools::ResizeThreadPool(
        static_cast<milvus::ThreadPoolPriority>(priority), ratio);
}

void
CleanPluginLoader() {
    milvus::storage::PluginLoader::GetInstance().unloadAll();
}

CStatus
InitPluginLoader(const char* plugin_path) {
    try {
        milvus::storage::PluginLoader::GetInstance().load(plugin_path);
        return milvus::SuccessCStatus();
    }
    // Plugin callbacks can throw opaque messages containing configuration.
    // Sanitize before FailureCStatus: its untyped-exception observer also logs
    // the message. Keep the same code/OOM/fallback rules as the CGO boundary.
    catch (const std::bad_alloc&) {
        return milvus::FailureCStatus(
            milvus::MemAllocateFailed,
            "Plugin initialization ran out of memory");
    } catch (const milvus::SegcoreError& error) {
        return milvus::FailureCStatus(error.get_error_code(),
                                      "Native plugin initialization failed");
    } catch (const std::exception&) {
        const std::runtime_error safe_error(
            "Native plugin initialization failed");
        return milvus::FailureCStatus(&safe_error);
    } catch (...) {
        return milvus::FailureCStatus(
            milvus::UnexpectedError,
            "Unknown exception during native plugin initialization");
    }
}

CStatus
PutOrRefPluginContext(CPluginContext c_plugin_context) {
    try {
        if (!c_plugin_context.key || !*c_plugin_context.key) {
            return milvus::FailureCStatus(milvus::InvalidParameter,
                                          "missing plugin context key");
        }
        auto cipherPluginPtr =
            milvus::storage::PluginLoader::GetInstance().getCipherPlugin();
        if (!cipherPluginPtr) {
            return milvus::FailureCStatus(milvus::UnexpectedError,
                                          "cipher plugin not loaded");
        }
        cipherPluginPtr->Update(c_plugin_context.ez_id,
                                c_plugin_context.collection_id,
                                std::string(c_plugin_context.key));
        return milvus::SuccessCStatus();
    } catch (const std::exception& e) {
        return milvus::FailureCStatus(&e);
    } catch (...) {
        return milvus::FailureCStatus(milvus::UnexpectedError,
                                      "unknown exception");
    }
}

CStatus
UnRefPluginContext(CPluginContext c_plugin_context) {
    try {
        auto cipherPluginPtr =
            milvus::storage::PluginLoader::GetInstance().getCipherPlugin();
        if (!cipherPluginPtr) {
            return milvus::FailureCStatus(milvus::UnexpectedError,
                                          "cipher plugin not loaded");
        }
        cipherPluginPtr->Update(
            c_plugin_context.ez_id, c_plugin_context.collection_id, "");
        return milvus::SuccessCStatus();
    } catch (const std::exception& e) {
        return milvus::FailureCStatus(&e);
    } catch (...) {
        return milvus::FailureCStatus(milvus::UnexpectedError,
                                      "unknown exception");
    }
}

CStatus
InitCredentialBrokerPolicy(const char* endpoints_json) {
    try {
        const auto status = ::InitCredentialBrokerPolicy(
            std::string(endpoints_json ? endpoints_json : "[]"));
        if (!status.ok()) {
            return milvus::FailureCStatus(milvus::ConfigInvalid,
                                          status.ToString().c_str());
        }
        return milvus::SuccessCStatus();
    } catch (std::exception& e) {
        return milvus::FailureCStatus(&e);
    }
}

CStatus
InitExternalServerIdentityPolicy(bool allowed) {
    ::SetExternalServerIdentityAllowed(allowed);
    return milvus::SuccessCStatus();
}
