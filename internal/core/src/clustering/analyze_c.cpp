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
#include <iosfwd>
#include <memory>
#include <string>
#include <unordered_map>
#include <utility>

#include "analyze_c.h"
#include "bitset/common.h"
#include "clustering/KmeansClustering.h"
#include "common/CGoCatch.h"
#include "common/EasyAssert.h"
#include "common/Types.h"
#include "fmt/core.h"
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
BuildAnalyzeFileContext(const proto::clustering::AnalyzeInfo& info,
                        const CPluginContext* plugin_context) {
    auto field_id = info.field_schema().fieldid();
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
RunAnalyzeImpl(CAnalyze* res_analyze,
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
        auto analyze_info =
            std::make_unique<milvus::proto::clustering::AnalyzeInfo>();
        if (!serialized_analyze_info || len == 0 || len > INT32_MAX ||
            !analyze_info->ParseFromArray(serialized_analyze_info,
                                          static_cast<int>(len))) {
            return FailureCStatus(DataFormatBroken,
                                  "Unmarshal analyze info failed");
        }

        folly::CancellationToken token;
        if (cancellation_source) {
            token = static_cast<folly::CancellationSource*>(cancellation_source)
                        ->getToken();
            if (token.isCancellationRequested()) {
                return FailureCStatus(FollyCancel, "Analyze canceled");
            }
        }

        auto fileManagerContext =
            BuildAnalyzeFileContext(*analyze_info, plugin_context);
        auto clusteringJob =
            std::make_unique<milvus::clustering::KmeansClustering>(
                fileManagerContext);

        if (analyze_info->max_normal_groups() > 0) {
            clusteringJob->RunClusterStatsInit(*analyze_info, token);
            if (token.isCancellationRequested()) {
                return FailureCStatus(FollyCancel, "Analyze canceled");
            }
        } else {
            auto field_type =
                static_cast<DataType>(analyze_info->field_schema().data_type());
            if (field_type != DataType::VECTOR_FLOAT) {
                throw SegcoreError(
                    DataTypeInvalid,
                    fmt::format("invalid data type for clustering is {}",
                                int(field_type)));
            }
            clusteringJob->Run<float>(*analyze_info);
        }

        *res_analyze = clusteringJob.release();
        return CStatus{Success, ""};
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
        const uint64_t len,
        const CPluginContext* plugin_context) {
    SCOPE_CGO_CALL_METRIC();
    return RunAnalyzeImpl(
        res_analyze, serialized_analyze_info, len, plugin_context, nullptr);
}

CStatus
AnalyzeWithCancellation(CAnalyze* res_analyze,
                        const uint8_t* serialized_analyze_info,
                        uint64_t len,
                        const CPluginContext* plugin_context,
                        void* cancellation_source) {
    SCOPE_CGO_CALL_METRIC();
    return RunAnalyzeImpl(res_analyze,
                          serialized_analyze_info,
                          len,
                          plugin_context,
                          cancellation_source);
}

CStatus
DeleteAnalyze(CAnalyze analyze) {
    SCOPE_CGO_CALL_METRIC();

    auto status = CStatus();
    try {
        AssertInfo(analyze, "failed to delete analyze, passed index was null");
        auto real_analyze =
            reinterpret_cast<milvus::clustering::KmeansClustering*>(analyze);
        delete real_analyze;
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
                     int64_t* centroid_file_size,
                     void* id_mapping_paths,
                     int64_t* id_mapping_sizes) {
    SCOPE_CGO_CALL_METRIC();

    auto status = CStatus();
    try {
        AssertInfo(analyze,
                   "failed to serialize analyze to binary set, passed index "
                   "was null");
        auto real_analyze =
            reinterpret_cast<milvus::clustering::KmeansClustering*>(analyze);
        const auto& res = real_analyze->GetClusteringResultMeta();
        *centroid_path = res.centroid_path.data();
        *centroid_file_size = res.centroid_file_size;
        const auto& map = res.id_mappings;
        const char** id_mapping_paths_ =
            reinterpret_cast<const char**>(id_mapping_paths);

        size_t i = 0;
        for (const auto& it : map) {
            id_mapping_paths_[i] = it.first.data();
            id_mapping_sizes[i] = it.second;
            i++;
        }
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
GetAnalyzeClusterInitResult(CAnalyze analyze,
                            int64_t* num_centroids,
                            int64_t* dim,
                            const float** centroids_fp32,
                            const int32_t** group_offsets) {
    SCOPE_CGO_CALL_METRIC();
    try {
        AssertInfo(
            analyze && num_centroids && dim && centroids_fp32 && group_offsets,
            "invalid Analyze cluster init result arguments");
        const auto* real_analyze =
            reinterpret_cast<const milvus::clustering::KmeansClustering*>(
                analyze);
        *num_centroids = real_analyze->NumTrainedCentroids();
        *dim = real_analyze->TrainedDim();
        if (*num_centroids <= 0) {
            *centroids_fp32 = nullptr;
            *group_offsets = nullptr;
        } else {
            *centroids_fp32 = real_analyze->TrainedCentroidsFP32().data();
            *group_offsets = real_analyze->TrainedGroupOffsets().data();
        }
        return CStatus{Success, ""};
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}
