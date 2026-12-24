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

#include "segcore/indexing/TextMatchIndexLoader.h"
#include "common/Utils.h"

#include <algorithm>
#include <charconv>
#include <cstdint>
#include <filesystem>
#include <limits>
#include <string>
#include <string_view>
#include <utility>
#include "folly/ScopeGuard.h"
#include "folly/coro/BlockingWait.h"
#include "storage/LoadScheduling.h"

#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "common/ScopedTimer.h"
#include "fmt/core.h"
#include "glog/logging.h"
#include "index/Families.h"
#include "index/Meta.h"
#include "index/PackedIndexLoad.h"
#include "index/LegacyIndexLoad.h"
#include "index/LoadResource.h"
#include "storage/LoadConfig.h"
#include "index/Utils.h"
#include "index/contracts/Registry.h"
#include "log/Log.h"
#include "segcore/CacheMetricAttribution.h"
#include "segcore/Utils.h"
#include "storage/ThreadPools.h"
#include "storage/artifact/FileSource.h"
#include "storage/artifact/LoadOptions.h"

namespace milvus::segcore {
namespace {

bool
IsPackedV3(const std::vector<std::string>& paths) {
    return paths.size() == 1 && std::filesystem::path(paths.front())
                                    .filename()
                                    .string()
                                    .ends_with(".v3");
}

}  // namespace

namespace {

// Bound the element document count using the capacity validated in the schema.
int64_t
EstimateElementDocumentCount(const proto::schema::FieldSchema& schema,
                             int64_t num_rows) {
    int64_t capacity = 1;
    for (const auto& param : schema.type_params()) {
        if (param.key() != "max_capacity") {
            continue;
        }
        std::string_view value = param.value();
        if (value.starts_with('+')) {
            value.remove_prefix(1);
        }
        int64_t parsed = 0;
        const auto* end = value.data() + value.size();
        const auto [ptr, ec] = std::from_chars(value.data(), end, parsed);
        if (ec == std::errc{} && ptr == end) {
            capacity = std::max(capacity, parsed);
        }
    }
    const auto max = std::numeric_limits<int64_t>::max();
    return num_rows > max / capacity
               ? max
               : std::max<int64_t>(num_rows, 0) * capacity;
}

int64_t
EstimateValidityBitmapBytes(int64_t num_rows) {
    constexpr int64_t kWordBytes = sizeof(uint64_t);
    constexpr int64_t kBitsPerWord = kWordBytes * 8;
    if (num_rows <= 0) {
        return 0;
    }
    return ((num_rows - 1) / kBitsPerWord + 1) * kWordBytes;
}

struct TextFieldDomain {
    DataType value_type;
    bool elements;
};

TextFieldDomain
ResolveTextFieldDomain(const proto::schema::FieldSchema& schema) {
    const bool elements =
        schema.data_type() == proto::schema::DataType::Array &&
        schema.element_type() == proto::schema::DataType::VarChar &&
        IsStructSubField(schema.name());
    const auto value_type = elements
                                ? DataType::VARCHAR
                                : static_cast<DataType>(schema.data_type());
    AssertInfo(IsStringDataType(value_type),
               "text index requires a string field type");
    return TextFieldDomain{value_type, elements};
}

void
FillTextCapabilityConfig(milvus::Config& config,
                         DataType value_type,
                         bool elements) {
    config["field_type"] = static_cast<int32_t>(value_type);
    config["value_type"] = static_cast<int32_t>(value_type);
    config["nested"] = elements;
    config["is_nested"] = elements;
}

}  // namespace

std::optional<StaticIndexCapability>
TextMatchIndexLoader::DeriveStaticCapability(
    const proto::schema::FieldSchema& schema) {
    const auto domain = ResolveTextFieldDomain(schema);
    const auto loader_entry = milvus::index::LoaderRegistry::Instance().Lookup(
        milvus::index::families::kText);
    if (!static_cast<bool>(loader_entry)) {
        return std::nullopt;
    }
    milvus::Config config;
    FillTextCapabilityConfig(config, domain.value_type, domain.elements);
    return StaticIndexCapability{
        .family = std::string(milvus::index::families::kText),
        .value_type = domain.value_type,
        .caps = loader_entry.derive_caps(config),
    };
}

TextMatchIndexLoader::TextMatchIndexLoader(
    TextMatchIndexLoadInfo load_info,
    milvus::storage::FileManagerContext file_manager_context,
    milvus::Config config,
    milvus::OpContext* op_ctx)
    : load_info_(std::move(load_info)),
      file_manager_context_(std::move(file_manager_context)),
      estimated_document_count_(load_info_.num_rows),
      config_(std::move(config)),
      key_(fmt::format(
          "seg_{}_textindex_{}", load_info_.segment_id, load_info_.field_id)),
      meta_(load_info_.enable_mmap ? milvus::cachinglayer::StorageType::DISK
                                   : milvus::cachinglayer::StorageType::MEMORY,
            milvus::cachinglayer::CellIdMappingMode::ALWAYS_ZERO,
            milvus::segcore::getCellDataType(/* is_vector */ false,
                                             /* is_index */ true),
            milvus::segcore::getCacheWarmupPolicy(load_info_.warmup_policy,
                                                  /* is_vector */ false,
                                                  /* is_index */ true),
            /* support_eviction */ true,
            std::nullopt,
            milvus::segcore::MetricAttributionFromShard(load_info_.shard)) {
    milvus::index::IndexFamily family = milvus::index::families::kText;
    const auto& schema = file_manager_context_.fieldDataMeta.field_schema;
    const auto domain = ResolveTextFieldDomain(schema);
    const auto value_type = domain.value_type;
    // The segment row count cannot validate the cardinality of an element index.
    // Its reader obtains the document count from the persisted Tantivy index.
    if (domain.elements) {
        estimated_document_count_ =
            EstimateElementDocumentCount(schema, load_info_.num_rows);
        config_.erase(INDEX_NUM_ROWS_KEY);
    } else {
        config_[INDEX_NUM_ROWS_KEY] = load_info_.num_rows;
    }
    FillTextCapabilityConfig(config_, value_type, domain.elements);
    config_["analyzer_name"] = "milvus_tokenizer";
    config_["analyzer_params"] = load_info_.analyzer_params;
    config_[milvus::index::ENABLE_MMAP] = load_info_.enable_mmap;
    const auto loader_entry =
        milvus::index::LoaderRegistry::Instance().Lookup(family);
    AssertInfo(static_cast<bool>(loader_entry),
               "no index loader is registered for family {}",
               family);
    family_ = std::move(family);
    value_type_ = value_type;
    caps_ = loader_entry.derive_caps(config_);
    const auto files = index::GetValueFromConfig<std::vector<std::string>>(
        config_, index::INDEX_FILES);
    file_manager_context_.use_async_load =
        file_manager_context_.use_async_load.value_or(
            milvus::storage::LoadAsyncReadEnabled());
    index::IndexLoadContext metadata_ctx(
        op_ctx,
        index::GetValueFromConfig<int32_t>(config_, LOAD_PRIORITY).value_or(0));
    if (files && files->size() == 1 && files->front().ends_with(".v3")) {
        auto resources = index::ScalarIndexFileLoadResource(
            DataType::VARCHAR,
            load_info_.index_size,
            {{index::INDEX_TYPE, index::INVERTED_INDEX_TYPE},
             {index::SCALAR_INDEX_ENGINE_VERSION, "3"}},
            load_info_.enable_mmap,
            estimated_document_count_,
            *files,
            file_manager_context_,
            storage::ArtifactStorageNamespace::TextLog,
            &metadata_ctx.ctx);
        file_load_resource_request_ = resources.request;
        shared_overhead_ = resources.shared_overhead;
        meta_.loading_overhead_config = std::move(resources.overhead);
    } else if (files && !files->empty() &&
               *file_manager_context_.use_async_load) {
        storage::LoadOptions options;
        options.op_ctx = &metadata_ctx.ctx;
        const std::map<std::string, std::string> params{
            {index::INDEX_TYPE, index::INVERTED_INDEX_TYPE}};
        auto inspect = [&]() -> folly::coro::Task<LoadResourceRequest> {
            prepared_source_ = co_await storage::V1RemoteSource::OpenAsync(
                file_manager_context_,
                *files,
                options,
                storage::ArtifactStorageNamespace::TextLog,
                storage::V1SourceLayout::DiskFiles);
            auto detach = folly::makeGuard([&] {
                prepared_source_->SetLoadContext(
                    proto::common::LoadPriority::HIGH, {});
            });
            co_return co_await index::LegacyScalarIndexLoadResourceAsync(
                DataType::VARCHAR,
                load_info_.index_size,
                params,
                load_info_.enable_mmap,
                estimated_document_count_,
                *prepared_source_);
        };
        file_load_resource_request_ =
            folly::coro::blockingWait(folly::coro::co_withExecutor(
                storage::ResolveLoadExecutor(
                    {},
                    &metadata_ctx.ctx,
                    milvus::ResolveLoadPriority(&metadata_ctx.ctx)),
                inspect()));
        if (meta_.cache_warmup_policy ==
            CacheWarmupPolicy::CacheWarmupPolicy_Disable) {
            prepared_source_.reset();
        }
    }
}

milvus::cachinglayer::LoadingResourceUsage
TextMatchIndexLoader::EstimatedResources() const {
    if (file_load_resource_request_) {
        const auto& request = *file_load_resource_request_;
        return {milvus::cachinglayer::ResourceUsage(request.final_memory_cost,
                                                    request.final_disk_cost),
                milvus::cachinglayer::ResourceUsage(
                    request.max_memory_cost - request.final_memory_cost -
                        shared_overhead_.memory_bytes,
                    request.max_disk_cost - request.final_disk_cost),
                shared_overhead_};
    }
    // ignore the cid checking, because there is only one cell
    // Sync legacy files are decoded directly into one staging directory.
    auto bitmap_bytes = EstimateValidityBitmapBytes(estimated_document_count_);
    auto resident_bytes =
        bitmap_bytes +
        static_cast<int64_t>(index::kScalarIndexFixedResidentBytes);
    if (load_info_.enable_mmap) {
        return {{resident_bytes, load_info_.index_size},
                {load_info_.index_size, 0}};
    } else {
        return {{load_info_.index_size + resident_bytes, 0},
                {0, load_info_.index_size}};
    }
}

int64_t
TextMatchIndexLoader::StorageBytes() const {
    // ignore the cids checking, because there is only one cell
    constexpr int64_t MIN_STORAGE_BYTES = 1 * 1024 * 1024;
    return std::max(load_info_.index_size, MIN_STORAGE_BYTES);
}

index::IndexPtr
TextMatchIndexLoader::CreateIndex(milvus::OpContext* ctx) {
    // Preparation belongs only to the first attempt, including cancellation.
    auto prepared_source = std::move(prepared_source_);
    // Check for cancellation before loading text match index
    CheckCancellation(
        ctx, load_info_.segment_id, "TextMatchIndexLoader::CreateIndex()");

    const auto files =
        milvus::index::GetValueFromConfig<std::vector<std::string>>(
            config_, milvus::index::INDEX_FILES);
    AssertInfo(files.has_value() && !files->empty(),
               "text index file paths are empty");

    storage::LoadOptions options;
    options.enable_mmap = load_info_.enable_mmap;
    options.estimated_bytes = load_info_.index_size;
    options.params = config_;
    index::IndexLoadContext load_ctx(
        ctx,
        index::GetValueFromConfig<int32_t>(config_, "load_priority")
            .value_or(0));
    options.op_ctx = &load_ctx.ctx;
    // Text files are staged under localStorage with or without mmap.
    options.mmap_dir_path =
        (std::filesystem::path(LocalStagingRoot()) / TEXT_LOG_ROOT_PATH /
         std::to_string(file_manager_context_.indexMeta.build_id) /
         std::to_string(load_info_.segment_id) /
         std::to_string(load_info_.field_id) / "index")
            .string();
    const auto loader_entry =
        milvus::index::LoaderRegistry::Instance().Lookup(Family());
    AssertInfo(static_cast<bool>(loader_entry),
               "no index loader is registered for family {}",
               Family());

    const auto [loaded, overhead, shared_overhead] = EstimatedResources();
    const index::IndexCacheConfig cache{
        key_,
        meta_,
        loaded,
        overhead,
        StorageBytes(),
        index::GetValueFromConfig<int32_t>(config_, LOAD_PRIORITY).value_or(0),
        shared_overhead};
    index::IndexPtr index;
    {
        milvus::ScopedTimer timer(
            "text_match_index_load",
            [](double /*us*/) {
                // no specific metric defined for text match index load yet
            },
            milvus::ScopedTimer::LogLevel::Info);
        if (IsPackedV3(*files)) {
            index = loader_entry.Load(
                {index::IndexFiles{
                     file_manager_context_,
                     {files->front()},
                     index::PackedIndexStorageConfig{
                         storage::ArtifactStorageNamespace::TextLog}},
                 options,
                 cache});
        } else if (prepared_source) {
            index = loader_entry.Load(
                {index::OpenedIndexSource{index::LegacyIndexSource{
                     std::move(prepared_source), true}},
                 options,
                 cache});
        } else {
            index = loader_entry.Load(
                {index::IndexFiles{
                     file_manager_context_,
                     *files,
                     index::LegacyIndexStorageConfig{
                         storage::V1SourceLayout::DiskFiles,
                         storage::ArtifactStorageNamespace::TextLog}},
                 options,
                 cache});
        }
    }
    AssertInfo(index != nullptr, "text loader returned a null index");

    LOG_INFO("load text match index success for field:{} of segment:{}",
             load_info_.field_id,
             load_info_.segment_id);

    return index;
}

}  // namespace milvus::segcore
