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

#include <string.h>
#include <exception>
#include <memory>
#include <string>
#include <utility>

#include "analyze_c.h"
#include "clustering/ClusterAnalyze.h"
#include "common/CGoCatch.h"
#include "common/EasyAssert.h"
#include "common/Types.h"
#include "monitor/scope_metric.h"
#include "pb/clustering.pb.h"
#include "pb/schema.pb.h"
#include "storage/FileManager.h"
#include "storage/PluginLoader.h"
#include "storage/Types.h"
#include "storage/Util.h"
#include "storage/loon_ffi/util.h"
#include "type_c.h"

using namespace milvus;

namespace {
storage::FileManagerContext
AnalyzeFileContext(const proto::clustering::AnalyzeInfo& info,
                   const CPluginContext* plugin_context) {
    auto field_id = info.field_schema().fieldid();

    // init file manager
    milvus::storage::FieldDataMeta field_meta{info.collectionid(),
                                              info.partitionid(),
                                              0,
                                              field_id,
                                              info.field_schema()};

    milvus::storage::IndexMeta index_meta{
        0, field_id, info.buildid(), info.version()};
    auto storage_config = MakeStorageProperties(info.storage_config());
    auto chunk_manager = milvus::storage::CreateChunkManager(storage_config);
    auto fs = milvus::storage::InitArrowFileSystem(storage_config);

    milvus::storage::FileManagerContext fileManagerContext(
        field_meta, index_meta, chunk_manager, fs);

    // Loon FFI properties are required by the manifest read path
    // (GetFieldDatasFromManifest asserts they are set). They are inert for
    // V1 segments -- cache_raw_data_to_memory_internal never reads them --
    // so set them unconditionally rather than scanning manifest_paths.
    // Clustering analyze runs on native (non-external) collections, so
    // internal properties from the storage config suffice; the manifest
    // reader falls back to column name = field_id when no
    // storage_column_mapping is set.
    fileManagerContext.set_loon_ffi_properties(
        MakeInternalProperties(storage_config));

    if (plugin_context != nullptr) {
        AssertInfo(plugin_context->key != nullptr,
                   "cipher plugin context key is null");
        fileManagerContext.set_plugin_context(
            milvus::storage::PluginLoader::GetInstance()
                .registerCipherPluginContext(plugin_context->ez_id,
                                             plugin_context->collection_id,
                                             std::string(plugin_context->key)));
    }

    return fileManagerContext;
}

CStatus
RunAnalyze(CAnalyze* res_analyze,
           const uint8_t* serialized_analyze_info,
           uint64_t len,
           const CPluginContext* plugin_context,
           void* cancellation_source) {
    try {
        if (!res_analyze) {
            return FailureCStatus(DataFormatBroken,
                                  "null Analyze result pointer");
        }
        *res_analyze = nullptr;
        proto::clustering::AnalyzeInfo analyze_info;
        if (!serialized_analyze_info || len == 0 || len > INT32_MAX ||
            !analyze_info.ParseFromArray(serialized_analyze_info,
                                         static_cast<int>(len))) {
            return FailureCStatus(DataFormatBroken,
                                  "invalid serialized Analyze request");
        }
        if (analyze_info.mode() != proto::clustering::TrainAndAssign &&
            analyze_info.mode() != proto::clustering::AssignOnly) {
            return FailureCStatus(Unsupported, "unsupported Analyze mode");
        }
#if !__has_include("knowhere/cluster/centroid_drift.h")
        return FailureCStatus(
            Unsupported, "global Analyze requires the centroid drift engine");
#else
        folly::CancellationToken token;
        if (cancellation_source) {
            token = static_cast<folly::CancellationSource*>(cancellation_source)
                        ->getToken();
            if (token.isCancellationRequested()) {
                return FailureCStatus(FollyCancel, "Analyze canceled");
            }
        }
        auto context = AnalyzeFileContext(analyze_info, plugin_context);
        clustering::ClusterAnalyze job(context, token);
        job.Run(analyze_info);
        if (token.isCancellationRequested()) {
            return FailureCStatus(FollyCancel, "Analyze canceled");
        }
        *res_analyze = new std::pair<std::string, int64_t>(job.CentroidsPath(),
                                                           job.CentroidsSize());
        return CStatus{Success, ""};
#endif
    } catch (SegcoreError& e) {
        auto status = CStatus();
        status.error_code = e.get_error_code();
        status.error_msg = strdup(e.what());
        return status;
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}

}  // namespace

CStatus
Analyze(CAnalyze* res_analyze,
        const uint8_t* serialized_analyze_info,
        uint64_t len,
        const CPluginContext* plugin_context) {
    SCOPE_CGO_CALL_METRIC();
    return RunAnalyze(
        res_analyze, serialized_analyze_info, len, plugin_context, nullptr);
}

CStatus
AnalyzeWithCancellation(CAnalyze* res_analyze,
                        const uint8_t* serialized_analyze_info,
                        uint64_t len,
                        const CPluginContext* plugin_context,
                        void* cancellation_source) {
    SCOPE_CGO_CALL_METRIC();
    return RunAnalyze(res_analyze,
                      serialized_analyze_info,
                      len,
                      plugin_context,
                      cancellation_source);
}

CStatus
VisitClusterSample(const uint8_t* data,
                   uint64_t size,
                   const CPluginContext* plugin,
                   void* cancellation_source,
                   int64_t samples,
                   uint64_t seed,
                   uintptr_t user,
                   CSampleVisitor visitor) {
    try {
        proto::clustering::AnalyzeInfo info;
        if (!visitor || !data || size == 0 || size > INT32_MAX ||
            !info.ParseFromArray(data, static_cast<int>(size)))
            ThrowInfo(DataFormatBroken, "invalid group score sampling request");
        auto token =
            cancellation_source
                ? static_cast<folly::CancellationSource*>(cancellation_source)
                      ->getToken()
                : folly::CancellationToken{};
        if (token.isCancellationRequested())
            return FailureCStatus(FollyCancel, "cluster score canceled");
        clustering::ClusterAnalyze reader(AnalyzeFileContext(info, plugin),
                                          token);
        reader.VisitSample(
            info,
            samples,
            seed,
            [&](int64_t first, const uint8_t* values, int64_t rows) {
                if (!visitor(user, first, values, rows))
                    ThrowInfo(FollyCancel,
                              "cluster score sample visitor stopped");
            });
        return CStatus{Success, ""};
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}

CStatus
DeleteAnalyze(CAnalyze analyze) {
    SCOPE_CGO_CALL_METRIC();

    auto status = CStatus();
    try {
        AssertInfo(analyze, "failed to delete analyze, passed index was null");
        delete static_cast<std::pair<std::string, int64_t>*>(analyze);
        status.error_code = Success;
        status.error_msg = "";
    } catch (const std::exception& e) {
        status = milvus::FailureCStatus(&e);
    } catch (...) {
        status = milvus::FailureCStatus(milvus::UnexpectedError,
                                        "unknown exception");
    }
    return status;
}

CStatus
GetAnalyzeResultMeta(CAnalyze analyze,
                     const char** centroid_path,
                     int64_t* centroid_file_size) {
    try {
        AssertInfo(analyze && centroid_path && centroid_file_size,
                   "invalid Analyze result arguments");
        const auto* handle =
            static_cast<const std::pair<std::string, int64_t>*>(analyze);
        AssertInfo(!handle->first.empty(), "no Analyze centroids");
        *centroid_path = handle->first.c_str();
        *centroid_file_size = handle->second;
        return CStatus{Success, ""};
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}
